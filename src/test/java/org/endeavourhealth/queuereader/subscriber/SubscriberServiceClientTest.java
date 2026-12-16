package org.endeavourhealth.queuereader.subscriber;

import com.sun.net.httpserver.HttpServer;
import org.endeavourhealth.queuereader.casdoor.ServiceTokenProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class SubscriberServiceClientTest {

    private record Received(String path, String authorization, String patient, String batch, String sha256, String config, byte[] body) {
    }

    private final List<Received> received = new ArrayList<>();
    private final List<Integer> answers = new ArrayList<>();
    private final List<Duration> waits = new ArrayList<>();
    private HttpServer server;
    private int tokensIssued;
    private final ServiceTokenProvider tokens = new ServiceTokenProvider() {
        private String token;

        @Override
        public String getAccessToken() {
            if (token == null) {
                token = "token" + ++tokensIssued;
            }
            return token;
        }

        @Override
        public void invalidate() {
            token = null;
        }
    };

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            received.add(new Received(exchange.getRequestURI().toString(), exchange.getRequestHeaders().getFirst("Authorization"),
                    exchange.getRequestHeaders().getFirst("X-Vhp-Patient-Id"), exchange.getRequestHeaders().getFirst("X-Vhp-Batch-Id"),
                    exchange.getRequestHeaders().getFirst("X-Vhp-Content-Sha256"), exchange.getRequestHeaders().getFirst("X-Vhp-Subscriber-Config"),
                    exchange.getRequestBody().readAllBytes()));
            int status = answers.isEmpty() ? 201 : answers.remove(0);
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private SubscriberServiceClient client() {
        SubscriberServiceConfig config = new SubscriberServiceConfig("http://127.0.0.1:" + server.getAddress().getPort() + "/machine-api",
                Duration.ofSeconds(5), Duration.ofMinutes(20));
        return new SubscriberServiceClient(HttpClient.newHttpClient(), config, tokens, waits::add);
    }

    private final UUID id = UUID.randomUUID();
    private final UUID patient = UUID.randomUUID();

    private void send() throws Exception {
        client().sendBatch(7, "new_icb", id, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), null, patient, new byte[]{1, 2, 3});
    }

    @Test
    void sendsTheZipAndKeepsThePatientOutOfTheUrl() throws Exception {
        send();
        Received r = received.get(0);
        assertEquals("/machine-api/intake/7/batches/" + id, r.path());
        assertArrayEquals(new byte[]{1, 2, 3}, r.body());
        assertEquals("039058c6f2c0cb492c533b0a4d14ef77cc0f78abccced5287d84a1a2011cfb81", r.sha256());
        assertEquals(patient.toString(), r.patient());
        assertNull(r.batch());
        assertEquals("new_icb", r.config());
        assertEquals("Bearer token1", r.authorization());
        assertTrue(waits.isEmpty());
    }

    @Test
    void waitsOutAnOutage() throws Exception {
        answers.addAll(List.of(503, 502, 500));
        send();
        assertEquals(4, received.size());
        assertEquals(List.of(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(4)), waits);
    }

    @Test
    void givesUpAfterTheConfiguredTime() {
        server.stop(0);
        Exception ex = assertThrows(Exception.class, this::send);
        assertTrue(ex.getMessage().contains("did not take queued message " + id + " for new_icb after PT20M"), ex.getMessage());
        assertEquals(Duration.ofSeconds(30), waits.get(waits.size() - 1), "waits level off");
    }

    @Test
    void aRefusalFailsAtOnce() {
        answers.add(409);
        assertThrows(SubscriberServiceClient.Refused.class, this::send);
        assertEquals(1, received.size());
        assertTrue(waits.isEmpty());
    }

    @Test
    void anExpiredTokenIsReplacedOnce() throws Exception {
        answers.add(401);
        send();
        assertEquals(List.of("Bearer token1", "Bearer token2"), received.stream().map(Received::authorization).toList());
        answers.addAll(List.of(401, 401));
        assertThrows(SubscriberServiceClient.Refused.class, this::send);
    }

    @Test
    void lastMessage() throws Exception {
        UUID any = UUID.randomUUID();
        client().sendLastMessage(7, "new_icb", id, any, any, any, new Date(0), new Date(1000));
        assertEquals("/machine-api/intake/7/lastMessages/" + id, received.get(0).path());
        assertTrue(new String(received.get(0).body()).contains("\"extractDate\":\"1970-01-01T00:00:00Z\""));
    }
}
