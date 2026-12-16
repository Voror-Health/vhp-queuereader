package org.endeavourhealth.queuereader.subscriber;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class DeliveryRoutingTest {

    private final Map<String, Map<String, String>> config = new HashMap<>(Map.of("db_subscriber", new HashMap<>(), "global", new HashMap<>()));
    private int reads;

    private DeliveryRouting routing() {
        return new DeliveryRouting(appId -> {
            reads++;
            return config.get(appId);
        }, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
    }

    private void row(String name, String json) {
        config.get("db_subscriber").put(name, json);
    }

    private String error(int id) {
        return assertThrows(IllegalStateException.class, () -> routing().vhpSubscriberConfigName(id)).getMessage();
    }

    @Test
    void onlyTheNewSettingGoesToTheNewService() {
        row("live_icb", "{\"subscriber_type\":\"compass_v2\",\"remote_subscriber_id\":1}");
        row("old_v1", "{\"subscriber_type\":\"compass_v1\",\"remote_subscriber_id\":2}");
        row("new_icb", "{\"subscriber_type\":\"compass_v2\",\"remote_subscriber_id\":7,\"delivery\":\"vhp-subscriber\"}");
        row("internal", "{\"subscriber_type\":\"compass_v2\"}");
        DeliveryRouting routing = routing();
        assertEquals(Optional.empty(), routing.vhpSubscriberConfigName(1));
        assertEquals(Optional.empty(), routing.vhpSubscriberConfigName(2));
        assertEquals(Optional.of("new_icb"), routing.vhpSubscriberConfigName(7));
        assertEquals(2, reads, "one read of each app_id, then cached");
        assertEquals(List.of("new_icb (7)"), routing().describe());
    }

    @Test
    void existingSubscribersMayShareAnIdAsToday() {
        row("a", "{\"remote_subscriber_id\":1}");
        row("b", "{\"remote_subscriber_id\":1}");
        assertEquals(Optional.empty(), routing().vhpSubscriberConfigName(1));
    }

    @Test
    void aNewSubscriberSharingAnIdIsAnError() {
        row("live_icb", "{\"remote_subscriber_id\":1}");
        row("new_icb", "{\"subscriber_type\":\"compass_v2\",\"remote_subscriber_id\":1,\"delivery\":\"vhp-subscriber\"}");
        assertTrue(error(1).contains("live_icb, new_icb"));
    }

    @Test
    void neverGuesses() {
        assertTrue(error(99).contains("99"));
        row("typo", "{\"subscriber_type\":\"compass_v2\",\"remote_subscriber_id\":3,\"delivery\":\"vhp_subscriber\"}");
        assertTrue(error(3).contains("unknown \"delivery\" value 'vhp_subscriber'"));
        row("v1", "{\"subscriber_type\":\"compass_v1\",\"remote_subscriber_id\":4,\"delivery\":\"vhp-subscriber\"}");
        assertTrue(error(4).contains("compass_v2 only"));
        config.put("db_subscriber", null);
        assertTrue(error(1).contains("can't be read"));
    }

    @Test
    void aSubscriberAddedLaterIsFoundWithoutARestart() {
        row("live_icb", "{\"remote_subscriber_id\":1}");
        DeliveryRouting routing = routing();
        routing.vhpSubscriberConfigName(1);
        row("new_icb", "{\"subscriber_type\":\"compass_v2\",\"remote_subscriber_id\":7,\"delivery\":\"vhp-subscriber\"}");
        assertEquals(Optional.of("new_icb"), routing.vhpSubscriberConfigName(7));
    }

    @Test
    void rowsUnderGlobalAndUnreadableRows() {
        config.get("global").put("global_icb", "{\"remote_subscriber_id\":5}");
        config.get("global").put("logback", "<xml>remote_subscriber_id</xml>");
        assertEquals(Optional.empty(), routing().vhpSubscriberConfigName(5));
    }
}
