package org.endeavourhealth.queuereader.subscriber;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.endeavourhealth.queuereader.casdoor.CasdoorServiceAuth;
import org.endeavourhealth.queuereader.casdoor.ServiceTokenProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Date;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Hands batches to vhp-subscriber. A call returns only when the service has stored and committed the batch; the pipeline
 * deletes its own copy after that. Sending a batch again is safe, because the service recognises the queued message id.
 *
 * <p>If the service (or Casdoor) is down, calls wait and try again for {@link SubscriberServiceConfig#retryFor()}, so that
 * a restart of the service doesn't halt the Queue Reader. A 4xx answer fails at once: waiting wouldn't change it.</p>
 */
public final class SubscriberServiceClient {

    private static final Logger LOG = LoggerFactory.getLogger(SubscriberServiceClient.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration FIRST_WAIT = Duration.ofSeconds(1);
    private static final Duration LONGEST_WAIT = Duration.ofSeconds(30);

    private static volatile SubscriberServiceClient instance;

    /** So that tests don't wait. */
    interface Sleeper {
        void sleep(Duration duration) throws InterruptedException;
    }

    private final HttpClient http;
    private final SubscriberServiceConfig config;
    private final ServiceTokenProvider tokens;
    private final Sleeper sleeper;

    SubscriberServiceClient(HttpClient http, SubscriberServiceConfig config, ServiceTokenProvider tokens, Sleeper sleeper) {
        this.http = http;
        this.config = config;
        this.tokens = tokens;
        this.sleeper = sleeper;
    }

    public static SubscriberServiceClient create(SubscriberServiceConfig config, ServiceTokenProvider tokens) {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).version(HttpClient.Version.HTTP_1_1).build();
        return new SubscriberServiceClient(http, config, tokens, Thread::sleep);
    }

    /** Set up on first use, so that a Queue Reader with no such subscriber needs no config row. */
    public static SubscriberServiceClient getInstance() throws Exception {
        SubscriberServiceClient client = instance;
        if (client == null) {
            synchronized (SubscriberServiceClient.class) {
                client = instance;
                if (client == null) {
                    client = create(SubscriberServiceConfig.fromConfigManager(), CasdoorServiceAuth.getInstance());
                    instance = client;
                }
            }
        }
        return client;
    }

    public static void setInstance(SubscriberServiceClient client) {
        instance = client;
    }

    /** @param patientId null for admin data */
    public void sendBatch(int subscriberId, String configName, UUID queuedMessageId, UUID serviceId, UUID systemId, UUID exchangeId,
                          UUID batchId, UUID patientId, byte[] zip) throws Exception {
        HttpRequest.Builder request = request("/intake/" + subscriberId + "/batches/" + queuedMessageId, configName)
                .header("Content-Type", "application/zip")
                .header("X-Vhp-Content-Sha256", HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(zip)))
                .PUT(HttpRequest.BodyPublishers.ofByteArray(zip));
        //headers rather than the URL, which ends up in access logs
        header(request, "X-Vhp-Service-Id", serviceId);
        header(request, "X-Vhp-System-Id", systemId);
        header(request, "X-Vhp-Exchange-Id", exchangeId);
        header(request, "X-Vhp-Batch-Id", batchId);
        header(request, "X-Vhp-Patient-Id", patientId);
        send(request, "queued message " + queuedMessageId + " for " + configName);
    }

    public void sendLastMessage(int subscriberId, String configName, UUID queuedMessageId, UUID serviceId, UUID systemId, UUID exchangeId,
                                Date extractDate, Date extractCutoff) throws Exception {
        Map<String, String> body = new LinkedHashMap<>();
        body.put("serviceId", serviceId.toString());
        body.put("systemId", systemId.toString());
        body.put("exchangeId", exchangeId.toString());
        body.put("extractDate", extractDate.toInstant().toString());
        body.put("extractCutoff", extractCutoff.toInstant().toString());
        send(request("/intake/" + subscriberId + "/lastMessages/" + queuedMessageId, configName).header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body))), "last message " + queuedMessageId + " for " + configName);
    }

    private HttpRequest.Builder request(String path, String configName) {
        return HttpRequest.newBuilder(URI.create(config.url() + path)).timeout(config.timeout()).header("X-Vhp-Subscriber-Config", configName);
    }

    private static void header(HttpRequest.Builder request, String name, UUID value) {
        if (value != null) {
            request.header(name, value.toString());
        }
    }

    private void send(HttpRequest.Builder request, String what) throws Exception {
        long giveUpAt = System.nanoTime() + config.retryFor().toNanos();
        Duration waited = Duration.ZERO;
        Duration wait = FIRST_WAIT;
        while (true) {
            String problem;
            Exception cause = null;
            try {
                HttpResponse<String> response = sendOnce(request);
                int status = response.statusCode();
                if (status == 200 || status == 201 || status == 204) {
                    if (!waited.isZero()) {
                        LOG.info("vhp-subscriber took {} after {} of retries", what, waited);
                    }
                    return;
                }
                problem = "HTTP " + status + " - " + abbreviate(response.body());
                if (status < 500 && status != 408 && status != 429) {
                    throw new Refused("vhp-subscriber refused " + what + ": " + problem);
                }
            } catch (Refused | InterruptedException ex) {
                throw ex;
            } catch (Exception ex) {
                problem = ex.toString();
                cause = ex;
            }

            if (waited.compareTo(config.retryFor()) >= 0 || System.nanoTime() >= giveUpAt) {
                throw new Exception("vhp-subscriber did not take " + what + " after " + waited + " of retries: " + problem, cause);
            }
            LOG.warn("vhp-subscriber did not take {} ({}). Trying again in {}", what, problem, wait);
            sleeper.sleep(wait);
            waited = waited.plus(wait);
            wait = wait.multipliedBy(2).compareTo(LONGEST_WAIT) > 0 ? LONGEST_WAIT : wait.multipliedBy(2);
        }
    }

    private HttpResponse<String> sendOnce(HttpRequest.Builder request) throws Exception {
        HttpResponse<String> response = sendWithToken(request, tokens.getAccessToken());
        if (response.statusCode() == 401) {
            //token may have been revoked or the signing key rotated - get a fresh one and retry once
            tokens.invalidate();
            response = sendWithToken(request, tokens.getAccessToken());
        }
        return response;
    }

    private HttpResponse<String> sendWithToken(HttpRequest.Builder request, String token) throws Exception {
        return http.send(request.copy().header("Authorization", "Bearer " + token).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String abbreviate(String s) {
        return s == null ? "" : s.length() > 300 ? s.substring(0, 300) + "..." : s;
    }

    /** The service said no, and will say no again. */
    static final class Refused extends Exception {
        Refused(String message) {
            super(message);
        }
    }
}
