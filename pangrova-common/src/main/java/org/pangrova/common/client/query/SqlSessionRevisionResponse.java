package org.pangrova.common.client.query;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonCreator;

import java.time.Instant;
import java.util.Map;
import java.util.HashMap;
import java.util.Set;
import java.util.Objects;
import java.util.UUID;

/** One immutable SQL session revision; not an authentication credential or query admission. */
public record SqlSessionRevisionResponse(
        @JsonProperty("session_id") UUID sessionId,
        @JsonProperty("revision") long revision,
        @JsonProperty("properties") Map<String, String> properties,
        @JsonProperty("expires_at") Instant expiresAt) {
    public SqlSessionRevisionResponse {
        Objects.requireNonNull(sessionId, "session ID");
        Objects.requireNonNull(expiresAt, "expiry");
        if (revision < 0) throw new IllegalArgumentException("Invalid SQL session revision");
        properties = Map.copyOf(properties);
    }

    /** Receipt decoding requires all four fields and exact numeric revision representation. */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static SqlSessionRevisionResponse fromWire(Map<String, Object> fields) {
        if (fields == null || !fields.keySet().equals(Set.of("session_id", "revision", "properties", "expires_at"))
                || !(fields.get("session_id") instanceof String id)
                || !(fields.get("expires_at") instanceof String expires)
                || !(fields.get("properties") instanceof Map<?, ?> rawProperties)) {
            throw new IllegalArgumentException("Invalid SQL session receipt");
        }
        var selected = new SqlSessionSelection(id, SqlSessionSelection.exactRevision(fields.get("revision")));
        var properties = new HashMap<String, String>();
        rawProperties.forEach((key, value) -> {
            if (!(key instanceof String name) || !(value instanceof String text)) {
                throw new IllegalArgumentException("Invalid SQL session receipt");
            }
            properties.put(name, text);
        });
        return new SqlSessionRevisionResponse(selected.uuid(), selected.revision(), properties, Instant.parse(expires));
    }

    @Override
    public Map<String, String> properties() {
        return Map.copyOf(properties);
    }

    @JsonIgnore
    public SqlSessionSelection selection() {
        return new SqlSessionSelection(sessionId, revision);
    }
}
