package org.endeavourhealth.queuereader;

import com.sun.net.httpserver.HttpServer;
import org.endeavourhealth.core.configuration.PostToRestConfig;
import org.endeavourhealth.core.database.dal.audit.models.Exchange;
import org.endeavourhealth.core.database.dal.audit.models.HeaderKeys;
import org.endeavourhealth.core.messaging.pipeline.PipelineException;
import org.endeavourhealth.core.messaging.pipeline.components.PostToRest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The library code still uses the javax.ws.rs client API (PostToRest, Snomed, EmisCsvHelper, UPRN). This app
 * bundles Jersey 2.48 for it instead of the Endeavour BOM's 2.25.1. Run the unchanged PostToRest pipeline
 * component against a local HTTP server to prove that client works on Java 21.
 */
class PostToRestJerseyClientTest {

    private HttpServer server;
    private String baseUrl;
    private final List<String> received = new CopyOnWriteArrayList<>();
    private volatile int status = 200;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/receive", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            received.add(exchange.getRequestMethod() + " " + exchange.getRequestHeaders().getFirst("SenderLocalIdentifier") + " " + body);
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        server.start();
        baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private static Exchange exchange(String destination) {
        Exchange exchange = new Exchange();
        exchange.setId(UUID.randomUUID());
        exchange.setHeaders(new HashMap<>());
        exchange.setBody("{\"hello\":\"world\"}");
        exchange.setHeader(HeaderKeys.DestinationAddress, destination);
        exchange.setHeader(HeaderKeys.ContentType, "application/json");
        exchange.setHeader(HeaderKeys.SenderLocalIdentifier, "F82001");
        return exchange;
    }

    @Test
    void postsExchangeBodyWithJersey2Client() throws Exception {
        PostToRestConfig config = new PostToRestConfig();
        config.setSendHeaders(HeaderKeys.SenderLocalIdentifier);

        new PostToRest(config).baseProcess(exchange(baseUrl + "/receive"));

        assertEquals(List.of("POST F82001 {\"hello\":\"world\"}"), received);
    }

    @Test
    void nonOkResponseFailsThePipelineComponent() {
        status = 500;
        assertThrows(PipelineException.class,
                () -> new PostToRest(new PostToRestConfig()).baseProcess(exchange(baseUrl + "/receive")));
    }

    @Test
    void jaxRsImplementationIsJersey248() {
        javax.ws.rs.client.Client client = javax.ws.rs.client.ClientBuilder.newClient();
        try {
            assertEquals("org.glassfish.jersey.client.JerseyClient", client.getClass().getName());
            String jar = String.valueOf(client.getClass().getProtectionDomain().getCodeSource().getLocation());
            assertTrue(jar.contains("2.48"), "Jersey client loaded from " + jar);
        } finally {
            client.close();
        }
    }
}
