package org.endeavourhealth.core.queueing;

import org.endeavourhealth.core.configuration.PostMessageToExchangeConfig;
import org.junit.jupiter.api.Test;

import javax.ws.rs.BadRequestException;
import java.io.InputStream;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import static org.endeavourhealth.core.queueing.QueueHelper.ExchangeName.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * DDS-UI's "Post to exchange" (ExchangeAuditEndpoint -> QueueHelper.postToExchange, every post mode) looks up the
 * PostMessageToExchange config for the chosen stage. The library only accepted an exchange named exactly EdsInbound
 * (etc.). The override accepts any exchange whose name contains the stage word (.*Inbound.*), taken from the
 * messaging API / queue reader pipeline config, with the routings config row breaking ties.
 */
class QueueHelperOverrideTest {

    @Test
    void overrideIsTheLoadedClass() {
        URL location = QueueHelper.class.getProtectionDomain().getCodeSource().getLocation();
        assertFalse(location.toString().endsWith(".jar"), "QueueHelper loaded from " + location);
    }

    @Test
    void fromNameAcceptsAnyNameWithTheStageWord() {
        //the front end sends "edsInbound" / "edsProtocol"; the queue reader's EMIS fix sends "EdsInbound"
        assertEquals(INBOUND, QueueHelper.ExchangeName.fromName("edsInbound"));
        assertEquals(INBOUND, QueueHelper.ExchangeName.fromName("EdsInbound"));
        assertEquals(INBOUND, QueueHelper.ExchangeName.fromName("VhpInbound"));
        assertEquals(INBOUND, QueueHelper.ExchangeName.fromName("Inbound"));
        assertEquals(INBOUND, QueueHelper.ExchangeName.fromName("XyzInbound"));
        assertEquals(INBOUND, QueueHelper.ExchangeName.fromName("north-inbound-live"));
        assertEquals(PROTOCOL, QueueHelper.ExchangeName.fromName("vhpprotocol"));
        assertEquals(SUBSCRIBER, QueueHelper.ExchangeName.fromName("VhpSubscriber"));
        assertThrows(IllegalArgumentException.class, () -> QueueHelper.ExchangeName.fromName("VhpResponse"));
        assertThrows(IllegalArgumentException.class, () -> QueueHelper.ExchangeName.fromName("InboundProtocol"), "ambiguous");
        assertThrows(IllegalArgumentException.class, () -> QueueHelper.ExchangeName.fromName(null));
    }

    @Test
    void deadLetterExchangesNeverMatch() {
        assertFalse(INBOUND.matches("VhpInbound-DLE"));
        assertFalse(INBOUND.matches("VhpInbound-dlq"));
        assertTrue(INBOUND.matches("VhpInbound"));
    }

    @Test
    void getNameIsStillTheEndeavourName() {
        //exchange events ("Manually pushed into EdsInbound exchange") are matched on by OpenEnvelope and routines
        assertEquals("EdsInbound", INBOUND.getName());
        assertEquals("EdsProtocol", PROTOCOL.getName());
    }

    @Test
    void findsVhpInboundInTheVhpMessagingApiConfig() throws Exception {
        //the api-configuration row from demo3 (app_id messaging-api), which posts to VhpInbound
        List<PostMessageToExchangeConfig> found = QueueHelper.findExchangeConfigs(resource("/queueing/vhp-api-configuration.xml"));

        PostMessageToExchangeConfig config = QueueHelper.chooseExchangeConfig(found, INBOUND, Set.of());
        assertEquals("VhpInbound", config.getExchange(), "posts to the exchange the config names");

        assertThrows(BadRequestException.class, () -> QueueHelper.chooseExchangeConfig(found, PROTOCOL, Set.of()),
                "no protocol exchange in that config");
    }

    @Test
    void stillFindsEdsInbound() throws Exception {
        String xml = resource("/queueing/vhp-api-configuration.xml").replace("VhpInbound", "EdsInbound");
        PostMessageToExchangeConfig config = QueueHelper.chooseExchangeConfig(QueueHelper.findExchangeConfigs(xml), INBOUND, Set.of());
        assertEquals("EdsInbound", config.getExchange());
    }

    @Test
    void findsACustomExchangeName() throws Exception {
        //neither EdsInbound nor VhpInbound: the name pattern finds it
        String xml = resource("/queueing/vhp-api-configuration.xml").replace("VhpInbound", "NorthInboundLive");
        PostMessageToExchangeConfig config = QueueHelper.chooseExchangeConfig(QueueHelper.findExchangeConfigs(xml), INBOUND, Set.of());
        assertEquals("NorthInboundLive", config.getExchange());
    }

    @Test
    void standardNameWinsOverOtherMatches() {
        PostMessageToExchangeConfig config = QueueHelper.chooseExchangeConfig(
                configs("ProtocolBulk", "VhpProtocol", "OtherProtocol"), PROTOCOL, Set.of());
        assertEquals("VhpProtocol", config.getExchange());
    }

    @Test
    void routingsRowBreaksTies() {
        List<PostMessageToExchangeConfig> candidates = configs("NorthProtocol", "SouthProtocol", "NorthTransform");

        BadRequestException ex = assertThrows(BadRequestException.class,
                () -> QueueHelper.chooseExchangeConfig(candidates, PROTOCOL, Set.of()));
        assertTrue(ex.getMessage().contains("NorthProtocol") && ex.getMessage().contains("SouthProtocol"), ex.getMessage());

        PostMessageToExchangeConfig config = QueueHelper.chooseExchangeConfig(candidates, PROTOCOL,
                Set.of("southprotocol", "NorthTransform"));
        assertEquals("SouthProtocol", config.getExchange());

        //still ambiguous if the routings name both
        assertThrows(BadRequestException.class,
                () -> QueueHelper.chooseExchangeConfig(candidates, PROTOCOL, Set.of("NorthProtocol", "SouthProtocol")));
    }

    @Test
    void sameExchangeInSeveralPipelinesIsNotAmbiguous() {
        PostMessageToExchangeConfig config = QueueHelper.chooseExchangeConfig(
                configs("NorthProtocol", "northprotocol"), PROTOCOL, Collections.emptySet());
        assertEquals("NorthProtocol", config.getExchange());
    }

    @Test
    void parsesTheRoutingsRow() throws Exception {
        String json = "[{\"exchangeName\":\"VhpInbound\",\"regex\":\".*\",\"routeKey\":\"All\"},"
                + "{\"exchangeName\":\"NorthProtocol\",\"routeKey\":\"A\"},{\"routeKey\":\"B\"}]";
        Set<String> names = QueueHelper.parseRoutingExchangeNames(json);
        assertEquals(2, names.size());
        assertTrue(names.contains("vhpinbound"), "case-insensitive set");
        assertTrue(names.contains("NorthProtocol"));
    }

    @Test
    void nonXmlConfigGivesNoCandidates() {
        assertTrue(QueueHelper.findExchangeConfigs("{\"not\":\"xml\"}").isEmpty());
    }

    private static List<PostMessageToExchangeConfig> configs(String... exchanges) {
        List<PostMessageToExchangeConfig> ret = new ArrayList<>();
        for (String e: exchanges) {
            PostMessageToExchangeConfig c = new PostMessageToExchangeConfig();
            c.setExchange(e);
            ret.add(c);
        }
        return ret;
    }

    private static String resource(String path) throws Exception {
        try (InputStream in = QueueHelperOverrideTest.class.getResourceAsStream(path)) {
            assertNotNull(in, path);
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
