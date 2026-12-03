package org.pangrova.common.client.query;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonCreator;

import java.util.Objects;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Explicit durable SQL session revision carried with one query request. */
public record SqlSessionSelection(
        @JsonProperty("session_id") String sessionId,
        @JsonProperty("revision") Long revision) {
    public SqlSessionSelection {
        Objects.requireNonNull(sessionId, "session ID");
        if (!UUID.fromString(sessionId).toString().equals(sessionId) || revision == null || revision < 0) {
            throw new IllegalArgumentException("Invalid exact SQL session selection");
        }
    }

    public SqlSessionSelection(UUID sessionId, long revision) {
        this(Objects.requireNonNull(sessionId, "session ID").toString(), revision);
    }

    /** The HTTP boundary must not coerce fractional or textual revisions to integers. */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static SqlSessionSelection fromWire(Map<String, Object> fields) {
        if (fields == null || !fields.keySet().equals(Set.of("session_id", "revision"))
                || !(fields.get("session_id") instanceof String id)) {
            throw new IllegalArgumentException("Invalid exact SQL session selection");
        }
        return new SqlSessionSelection(id, exactRevision(fields.get("revision")));
    }

    static long exactRevision(Object value) {
        if (!(value instanceof Integer) && !(value instanceof Long)) {
            throw new IllegalArgumentException("Invalid exact SQL session revision");
        }
        return ((Number) value).longValue();
    }

    public UUID uuid() {
        return UUID.fromString(sessionId);
    }
}
