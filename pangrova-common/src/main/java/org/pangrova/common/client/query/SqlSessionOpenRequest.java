package org.pangrova.common.client.query;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;

/** Client-supplied SQL session defaults and an explicit millisecond lifetime. */
public record SqlSessionOpenRequest(
        @JsonProperty("properties") Map<String, String> properties,
        @JsonProperty("lifetime_ms") long lifetimeMillis) {
    public SqlSessionOpenRequest {
        properties = Map.copyOf(properties);
        if (lifetimeMillis <= 0) throw new IllegalArgumentException("Invalid SQL session lifetime");
    }
}
