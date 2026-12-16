package org.endeavourhealth.queuereader.subscriber;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.endeavourhealth.common.config.ConfigManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * Which external subscribers go to vhp-subscriber: those whose {@code db_subscriber} row has
 * {@code "delivery": "vhp-subscriber"}. Every other one stays on the original path (the data_generator tables).
 *
 * <p>The library hands over only the row's {@code remote_subscriber_id}, so the row is looked up by that. Anything
 * unclear is an error, never a guess: sending a subscriber's data down the other path would send it to the wrong place.</p>
 */
public final class DeliveryRouting {

    private static final Logger LOG = LoggerFactory.getLogger(DeliveryRouting.class);

    static final String DELIVERY = "delivery";
    static final String VHP_SUBSCRIBER = "vhp-subscriber";
    private static final Duration CACHE_TTL = Duration.ofMinutes(5);
    private static final ObjectMapper JSON = new ObjectMapper();

    private static volatile DeliveryRouting instance = new DeliveryRouting(ConfigManager::getConfigurations, Clock.systemUTC());

    private record Row(String configName, boolean vhpSubscriber, String problem) {
    }

    private final Function<String, Map<String, String>> configRows;
    private final Clock clock;
    private Map<Integer, List<Row>> rows;
    private Instant expires = Instant.MIN;

    /** @param configRows app_id to its rows (config_id to config_data), or null if they can't be read */
    public DeliveryRouting(Function<String, Map<String, String>> configRows, Clock clock) {
        this.configRows = configRows;
        this.clock = clock;
    }

    public static DeliveryRouting getInstance() {
        return instance;
    }

    public static void setInstance(DeliveryRouting routing) {
        instance = routing;
    }

    /**
     * @return the subscriber's config name if its data goes to vhp-subscriber; empty if it stays on the original path
     * @throws IllegalStateException if that can't be told
     */
    public synchronized Optional<String> vhpSubscriberConfigName(int remoteSubscriberId) {
        boolean fresh = false;
        if (rows == null || !clock.instant().isBefore(expires)) {
            load();
            fresh = true;
        }
        List<Row> found = rows.get(remoteSubscriberId);
        if (found == null && !fresh) {
            //a subscriber added since the rows were read
            load();
            found = rows.get(remoteSubscriberId);
        }
        if (found == null) {
            throw new IllegalStateException("No db_subscriber config row has remote_subscriber_id " + remoteSubscriberId
                    + ", so it isn't known where this subscriber's data goes");
        }
        for (Row row : found) {
            if (row.problem() != null) {
                throw new IllegalStateException("db_subscriber config row '" + row.configName() + "': " + row.problem());
            }
        }
        if (found.stream().noneMatch(Row::vhpSubscriber)) {
            return Optional.empty();
        }
        if (found.size() > 1) {
            throw new IllegalStateException("remote_subscriber_id " + remoteSubscriberId + " is used by several db_subscriber config rows ("
                    + String.join(", ", found.stream().map(Row::configName).sorted().toList())
                    + "), and at least one has \"delivery\": \"vhp-subscriber\". Give each its own id");
        }
        return Optional.of(found.get(0).configName());
    }

    /** The subscribers that go to vhp-subscriber, for the start-up log. */
    synchronized List<String> describe() {
        load();
        List<String> ret = new ArrayList<>();
        rows.forEach((id, list) -> list.stream().filter(r -> r.vhpSubscriber() || r.problem() != null)
                .forEach(r -> ret.add(r.configName() + " (" + id + ")" + (r.problem() == null ? "" : " ERROR: " + r.problem()))));
        return ret;
    }

    private void load() {
        Map<Integer, List<Row>> read = new HashMap<>();
        Map<String, String> subscribers = configRows.apply("db_subscriber");
        //ConfigManager falls back to global for a row that isn't under db_subscriber
        Map<String, String> global = configRows.apply("global");
        if (subscribers == null || global == null) {
            throw new IllegalStateException("The db_subscriber config rows can't be read, so it isn't known where subscriber data goes");
        }
        subscribers.forEach((name, data) -> add(read, name, data));
        global.forEach((name, data) -> {
            if (!subscribers.containsKey(name)) {
                add(read, name, data);
            }
        });
        rows = read;
        expires = clock.instant().plus(CACHE_TTL);
    }

    private static void add(Map<Integer, List<Row>> rows, String configName, String data) {
        if (data == null || !data.contains("remote_subscriber_id")) {
            return;
        }
        JsonNode json;
        try {
            json = JSON.readTree(data);
        } catch (Exception ex) {
            //the pipeline can't read this row either, so no data can come from it
            LOG.warn("Config row '{}' mentions remote_subscriber_id but isn't valid JSON: ignored", configName);
            return;
        }
        if (!json.has("remote_subscriber_id")) {
            return;
        }
        String problem = null;
        boolean vhpSubscriber = false;
        if (json.has(DELIVERY)) {
            String delivery = json.get(DELIVERY).asText();
            if (!VHP_SUBSCRIBER.equals(delivery)) {
                problem = "unknown \"delivery\" value '" + delivery + "' (use \"vhp-subscriber\", or leave it out for the original path)";
            } else if (!"compass_v2".equalsIgnoreCase(json.path("subscriber_type").asText())) {
                problem = "\"delivery\": \"vhp-subscriber\" is for subscriber_type compass_v2 only";
            } else {
                vhpSubscriber = true;
            }
        }
        rows.computeIfAbsent(json.get("remote_subscriber_id").asInt(), k -> new ArrayList<>()).add(new Row(configName, vhpSubscriber, problem));
    }
}
