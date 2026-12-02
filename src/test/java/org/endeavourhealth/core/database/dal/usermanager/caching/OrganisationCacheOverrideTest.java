package org.endeavourhealth.core.database.dal.usermanager.caching;

import org.endeavourhealth.core.subscribers.PublisherHelper;
import org.endeavourhealth.queuereader.datasteward.DataStewardClient;
import org.endeavourhealth.queuereader.casdoor.ServiceTokenProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.Authenticator;
import java.net.CookieHandler;
import java.net.ProxySelector;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Checks that the Queue Reader's OrganisationCache (not the common core jar's) is the one on the classpath, and
 * that the Endeavour code paths that check for a DPA end up asking DataSteward.
 */
class OrganisationCacheOverrideTest {

    private final List<String> requested = new CopyOnWriteArrayList<>();

    @AfterEach
    void reset() {
        DataStewardClient.shutdown();
    }

    private void installClient(String answer) {
        ServiceTokenProvider tokens = new ServiceTokenProvider() {
            @Override
            public String getAccessToken() {
                return "t";
            }

            @Override
            public void invalidate() {
            }
        };
        DataStewardClient.initialise(new DataStewardClient(new FakeHttpClient(answer, requested), "http://ds/machine-api",
                tokens, Duration.ofMinutes(5), Duration.ofSeconds(1), Clock.systemUTC()));
    }

    @Test
    void overrideShadowsLibraryClass() {
        String location = OrganisationCache.class.getProtectionDomain().getCodeSource().getLocation().toString();
        assertFalse(location.endsWith(".jar"), "OrganisationCache loaded from " + location);
    }

    @Test
    void organisationCacheAsksDataSteward() throws Exception {
        installClient("true");

        assertTrue(OrganisationCache.doesOrganisationHaveDPA("F82001"));
        assertEquals(List.of("http://ds/machine-api/organisation/hasDPA?organisationId=F82001"), requested);
    }

    @Test
    void publisherHelperFromMessagingCoreAsksDataSteward() throws Exception {
        //PublisherHelper is the unchanged eds-messaging-core class used by the DetermineRelevantProtocolIds
        //pipeline component
        installClient("false");

        assertFalse(PublisherHelper.hasDpa(null, null, "Y01234"));
        assertEquals(List.of("http://ds/machine-api/organisation/hasDPA?organisationId=Y01234"), requested);
    }

    @Test
    void notConfiguredIsAnErrorNotFalse() {
        IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> OrganisationCache.doesOrganisationHaveDPA("F82001"));
        assertTrue(ex.getMessage().contains("datasteward"));
    }

    @Test
    void flushCacheClearsDataStewardAnswers() throws Exception {
        installClient("true");

        OrganisationCache.doesOrganisationHaveDPA("F82001");
        OrganisationCache.doesOrganisationHaveDPA("F82001");
        assertEquals(1, requested.size());

        OrganisationCache.flushCache();
        OrganisationCache.doesOrganisationHaveDPA("F82001");
        assertEquals(2, requested.size());
    }

    /** Minimal in-memory HttpClient: every request gets 200 with the given body. */
    private static final class FakeHttpClient extends HttpClient {
        private final String body;
        private final List<String> requested;

        FakeHttpClient(String body, List<String> requested) {
            this.body = body;
            this.requested = requested;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler) throws IOException {
            requested.add(request.uri().toString());
            return (HttpResponse<T>) new HttpResponse<String>() {
                public int statusCode() { return 200; }
                public HttpRequest request() { return request; }
                public Optional<HttpResponse<String>> previousResponse() { return Optional.empty(); }
                public HttpHeaders headers() { return HttpHeaders.of(Map.of(), (a, b) -> true); }
                public String body() { return body; }
                public Optional<SSLSession> sslSession() { return Optional.empty(); }
                public java.net.URI uri() { return request.uri(); }
                public Version version() { return Version.HTTP_1_1; }
            };
        }

        @Override public Optional<CookieHandler> cookieHandler() { return Optional.empty(); }
        @Override public Optional<Duration> connectTimeout() { return Optional.empty(); }
        @Override public Redirect followRedirects() { return Redirect.NEVER; }
        @Override public Optional<ProxySelector> proxy() { return Optional.empty(); }
        @Override public SSLContext sslContext() { return null; }
        @Override public SSLParameters sslParameters() { return null; }
        @Override public Optional<Authenticator> authenticator() { return Optional.empty(); }
        @Override public Version version() { return Version.HTTP_1_1; }
        @Override public Optional<Executor> executor() { return Optional.empty(); }
        @Override public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest r, HttpResponse.BodyHandler<T> h) { throw new UnsupportedOperationException(); }
        @Override public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest r, HttpResponse.BodyHandler<T> h, HttpResponse.PushPromiseHandler<T> p) { throw new UnsupportedOperationException(); }
    }
}
