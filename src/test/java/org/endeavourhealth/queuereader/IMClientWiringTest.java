package org.endeavourhealth.queuereader;

import com.sun.net.httpserver.HttpServer;
import org.endeavourhealth.common.config.ConfigManager;
import org.endeavourhealth.common.config.ConfigManagerException;
import org.endeavourhealth.im.client.IMClient;
import org.endeavourhealth.queuereader.casdoor.CasdoorServiceAuth;
import org.endeavourhealth.queuereader.casdoor.ServiceTokenProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The transforms' IMClient is vhp-information-model's port, and it sends the Queue Reader's Casdoor service token
 * (set up by {@link QueueReaderServices}), not a token for a service user of its own.
 */
class IMClientWiringTest {

    private HttpServer im;
    private final List<String> authorizations = new ArrayList<>();
    private final AtomicInteger status = new AtomicInteger(200);

    /** IMClient's MetricsHelper needs ConfigManager's app_id (surefire's config DB is unreachable, as in production start-up failures). */
    @BeforeAll
    static void appId() {
        if (ConfigManager.getAppId() == null) {
            try {
                ConfigManager.Initialize("queuereader-test");
            } catch (ConfigManagerException expected) {
                // no config DB in unit tests; the app_id is set before the data access layer fails
            }
        }
        assertNotNull(ConfigManager.getAppId());
    }

    @BeforeEach
    void setUp() throws Exception {
        im = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        im.createContext("/", exchange -> {
            synchronized (authorizations) {
                authorizations.add(exchange.getRequestHeaders().getFirst("Authorization"));
            }
            byte[] body = (status.get() == 200 ? "R2_G30.." : "").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status.get(), body.length == 0 ? -1 : body.length);
            if (body.length > 0)
                exchange.getResponseBody().write(body);
            exchange.close();
        });
        im.start();
        IMClient.setImUrl("http://127.0.0.1:" + im.getAddress().getPort() + "/vhp-information-model");
        QueueReaderServices.initialiseIMClient();
    }

    @AfterEach
    void tearDown() {
        IMClient.setImUrl(null);
        IMClient.setTokenProvider(null);
        CasdoorServiceAuth.shutdown();
        im.stop(0);
    }

    @Test
    void theTransformsGetThePortedIMClient() {
        // the JDK 8 library 1.25 has no such field; QueueReaderServices.checkOverrides() would stop start-up
        assertDoesNotThrow(() -> IMClient.class.getDeclaredField("VHP_PORT"));
        assertDoesNotThrow(QueueReaderServices::checkOverrides);
    }

    @Test
    void imCallsCarryTheQueueReaderServiceToken() throws Exception {
        AtomicInteger invalidations = new AtomicInteger();
        CasdoorServiceAuth.initialise(new ServiceTokenProvider() {
            @Override
            public String getAccessToken() {
                return "queue-reader-token-" + invalidations.get();
            }

            @Override
            public void invalidate() {
                invalidations.incrementAndGet();
            }
        });

        assertEquals("R2_G30..", IMClient.getConceptIdForSchemeCode("READ2", "G30.."));
        assertEquals(List.of("Bearer queue-reader-token-0"), authorizations);

        // a 401 drops the queue reader's cached token, and the retry gets a new one
        status.set(401);
        assertThrows(java.io.IOException.class, () -> IMClient.getConceptIdForSchemeCode("READ2", "G30.."));
        assertEquals(1, invalidations.get());
        assertEquals("Bearer queue-reader-token-1", authorizations.get(authorizations.size() - 1));
    }

    @Test
    void withoutCasdoorEveryIMCallFailsNamingTheConfigRows() {
        assertFalse(CasdoorServiceAuth.isInitialised());
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> IMClient.getConceptIdForSchemeCode("READ2", "G30.."));
        assertTrue(e.getMessage().contains("datasteward"), e.getMessage());
        assertTrue(authorizations.isEmpty(), "nothing is sent without a token");
    }
}
