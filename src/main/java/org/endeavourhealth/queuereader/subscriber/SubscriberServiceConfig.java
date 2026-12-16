package org.endeavourhealth.queuereader.subscriber;

import com.fasterxml.jackson.databind.JsonNode;
import org.endeavourhealth.common.config.ConfigManager;

import java.time.Duration;

/**
 * Where vhp-subscriber is. Config row {@code vhp-subscriber} (app_id {@code queuereader} or {@code global}), needed only
 * once a subscriber has {@code "delivery": "vhp-subscriber"}:
 * <pre>
 * {
 *   "url": "https://&lt;host&gt;/vhp-subscriber/machine-api",   (required)
 *   "timeout-seconds": 60,                                (optional, default 60)
 *   "retry-minutes": 20                                   (optional, default 20)
 * }
 * </pre>
 *
 * @param retryFor how long to wait out an outage of vhp-subscriber. When this runs out the exchange fails, and after a
 *                 few failures the Queue Reader halts until someone restarts it. Keep it below RabbitMQ's consumer_timeout
 *                 (30 minutes by default), or RabbitMQ closes the channel first
 */
public record SubscriberServiceConfig(String url, Duration timeout, Duration retryFor) {

    public static final String CONFIG_ID = "vhp-subscriber";

    public static SubscriberServiceConfig fromConfigManager() throws Exception {
        JsonNode json = ConfigManager.getConfigurationAsJson(CONFIG_ID);
        if (json == null) {
            throw new IllegalStateException("No '" + CONFIG_ID + "' config found for app_id " + ConfigManager.getAppId()
                    + " - a subscriber has \"delivery\": \"vhp-subscriber\" but it isn't known where that service is");
        }
        return fromJson(json);
    }

    static SubscriberServiceConfig fromJson(JsonNode json) {
        String url = json.path("url").asText("");
        if (url.isBlank()) {
            throw new IllegalStateException("'url' must be set in the '" + CONFIG_ID + "' config");
        }
        return new SubscriberServiceConfig(url.endsWith("/") ? url.substring(0, url.length() - 1) : url,
                Duration.ofSeconds(json.path("timeout-seconds").asLong(60)), Duration.ofMinutes(json.path("retry-minutes").asLong(20)));
    }
}
