package org.endeavourhealth.core.database.rdbms.datagenerator;

import com.sun.net.httpserver.HttpServer;
import org.endeavourhealth.core.database.dal.DalProvider;
import org.endeavourhealth.queuereader.casdoor.ServiceTokenProvider;
import org.endeavourhealth.queuereader.subscriber.DeliveryRouting;
import org.endeavourhealth.queuereader.subscriber.SubscriberServiceClient;
import org.endeavourhealth.queuereader.subscriber.SubscriberServiceConfig;
import org.endeavourhealth.transform.common.ExchangeHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** The override is what the pipeline gets, and sends each subscriber down its own path. */
class SubscriberStagingOverrideTest {

    @AfterEach
    void reset() {
        SubscriberServiceClient.setInstance(null);
        DeliveryRouting.setInstance(new DeliveryRouting(org.endeavourhealth.common.config.ConfigManager::getConfigurations, Clock.systemUTC()));
    }

    private static void routing() {
        DeliveryRouting.setInstance(new DeliveryRouting(appId -> appId.equals("global") ? Map.of() : Map.of(
                "live_icb", "{\"subscriber_type\":\"compass_v2\",\"remote_subscriber_id\":1}",
                "new_icb", "{\"subscriber_type\":\"compass_v2\",\"remote_subscriber_id\":7,\"delivery\":\"vhp-subscriber\"}"), Clock.systemUTC()));
    }

    @Test
    void theLibraryFactoryReturnsTheOverride() {
        assertFalse(DalProvider.factorySubscriberZipFileUUIDs().getClass().getProtectionDomain().getCodeSource().getLocation().toString().endsWith(".jar"));
    }

    @Test
    void publicMethodsMatchTheLibrary() throws Exception {
        assertEquals(signatures(LibraryCopy.load()), signatures(RdbmsSubscriberZipFileUUIDsDal.class));
    }

    private static TreeSet<String> signatures(Class<?> cls) {
        TreeSet<String> ret = new TreeSet<>();
        Arrays.stream(cls.getDeclaredMethods()).filter(m -> java.lang.reflect.Modifier.isPublic(m.getModifiers())).forEach(m -> ret.add(m.toGenericString()));
        return ret;
    }

    @Test
    void aNewSubscribersBatchGoesToTheService() throws Exception {
        routing();
        List<String> paths = new ArrayList<>();
        List<byte[]> bodies = new ArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            paths.add(exchange.getRequestURI().getPath());
            bodies.add(exchange.getRequestBody().readAllBytes());
            exchange.sendResponseHeaders(201, -1);
            exchange.close();
        });
        server.start();
        try {
            SubscriberServiceClient.setInstance(SubscriberServiceClient.create(new SubscriberServiceConfig(
                    "http://127.0.0.1:" + server.getAddress().getPort(), Duration.ofSeconds(5), Duration.ZERO), new ServiceTokenProvider() {
                @Override
                public String getAccessToken() {
                    return "t";
                }

                @Override
                public void invalidate() {
                }
            }));
            UUID id = UUID.randomUUID();
            byte[] zip = {80, 75, 3, 4};
            //the dummy batch, so that no exchange_batch lookup is needed (there's no audit database in this test)
            DalProvider.factorySubscriberZipFileUUIDs().createSubscriberZipFileUUIDsEntity(7, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                    ExchangeHelper.DUMMY_BATCH_ID, id, Base64.getEncoder().encodeToString(zip));
            assertEquals(List.of("/intake/7/batches/" + id), paths);
            assertArrayEquals(zip, bodies.get(0));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void anExistingSubscribersBatchNeverReachesTheService() {
        routing();
        //no data_generator database here, so the library code fails; what matters is that the service isn't asked instead
        SubscriberServiceClient.setInstance(null);
        Exception ex = assertThrows(Exception.class, () -> DalProvider.factorySubscriberZipFileUUIDs().createSubscriberZipFileUUIDsEntity(
                1, null, null, null, UUID.randomUUID(), UUID.randomUUID(), "AAAA"));
        assertFalse(String.valueOf(ex.getMessage()).contains("vhp-subscriber"), ex.getMessage());
    }
}
