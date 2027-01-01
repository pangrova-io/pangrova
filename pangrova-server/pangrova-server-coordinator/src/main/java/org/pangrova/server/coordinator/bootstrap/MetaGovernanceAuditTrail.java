package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.core.type.TypeReference;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.governance.api.audit.GovernanceAuditEntry;
import org.pangrova.governance.api.audit.GovernanceAuditTrail;
import org.pangrova.governance.api.enums.OperationType;
import org.pangrova.persistence.security.api.audit.QueryableAuditEventWriter;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.audit.AuditEventQuery;
import org.pangrova.security.api.enums.AuditEventType;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collector;
import java.util.stream.Collectors;

/**
 * Durable governance audit backed by the authoritative Meta security audit owner.
 * The original operation identity is the audit event ID. Replaying the same
 * operation reuses that ID, so Meta applies the event once; a different payload
 * under the same ID conflicts rather than creating a second record.
 */
final class MetaGovernanceAuditTrail implements GovernanceAuditTrail {
    private static final String OPERATION = "governance.operation_type";
    private static final String RESOURCE = "governance.resource_path";
    private static final String BEFORE = "governance.before_state";
    private static final String AFTER = "governance.after_state";
    private static final String DETAILS = "governance.details";
    private static final TypeReference<Map<String, String>> MAP = new TypeReference<>() {};

    private final QueryableAuditEventWriter writer;

    MetaGovernanceAuditTrail(QueryableAuditEventWriter writer) {
        this.writer = Objects.requireNonNull(writer, "Durable Meta audit owner is required");
    }

    @Override
    public GovernanceAuditEntry record(String actor, OperationType operationType, String resourcePath,
            Map<String, String> beforeState, Map<String, String> afterState, String details) {
        return write("governance:" + UUID.randomUUID(), Instant.now(), actor, operationType, resourcePath,
                beforeState, afterState, details);
    }

    @Override
    public GovernanceAuditEntry recordOnce(String operationId, Instant timestamp, String actor,
            OperationType operationType, String resourcePath, Map<String, String> beforeState,
            Map<String, String> afterState, String details) {
        Objects.requireNonNull(operationId, "operationId must not be null");
        if (operationId.isBlank() || operationId.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Governance audit operation identity is invalid");
        }
        return write(operationId, Objects.requireNonNull(timestamp, "timestamp must not be null"), actor,
                operationType, resourcePath, beforeState, afterState, details);
    }

    private GovernanceAuditEntry write(String eventId, Instant timestamp, String actor,
            OperationType operationType, String resourcePath, Map<String, String> beforeState,
            Map<String, String> afterState, String details) {
        Objects.requireNonNull(actor, "actor must not be null");
        Objects.requireNonNull(operationType, "operationType must not be null");
        Objects.requireNonNull(resourcePath, "resourcePath must not be null");
        Map<String, String> before = beforeState == null ? Map.of() : Map.copyOf(beforeState);
        Map<String, String> after = afterState == null ? Map.of() : Map.copyOf(afterState);
        String description = details == null ? "" : details;
        Map<String, String> properties = Map.of(
                OPERATION, operationType.name(),
                RESOURCE, resourcePath,
                BEFORE, CanonicalJsonMapper.writeValueAsStringUnchecked(before),
                AFTER, CanonicalJsonMapper.writeValueAsStringUnchecked(after),
                DETAILS, description);
        AuditEvent event = new AuditEvent(eventId, eventType(operationType), timestamp, actor,
                null, null, null, null, null, null, null, List.of(), true, null, 0, 0, 0, properties);
        writer.write(event);
        return new GovernanceAuditEntry(entryId(eventId), timestamp, actor, operationType, resourcePath,
                before, after, description);
    }

    @Override
    public List<GovernanceAuditEntry> getEntriesForResource(String resourcePath) {
        Objects.requireNonNull(resourcePath, "resourcePath must not be null");
        return query(null, null, null, resourcePath);
    }

    @Override
    public List<GovernanceAuditEntry> getEntriesByActor(String actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return query(actor, null, null, null);
    }

    @Override
    public List<GovernanceAuditEntry> getEntriesInRange(Instant from, Instant to) {
        Objects.requireNonNull(from, "from must not be null");
        Objects.requireNonNull(to, "to must not be null");
        if (!from.isBefore(to)) return List.of();
        // The security index uses inclusive nanosecond boundaries.
        return query(null, from, to.minusNanos(1), null);
    }

    @Override
    public long entryCount() {
        return collect(null, null, null, Collectors.counting());
    }

    private List<GovernanceAuditEntry> query(String principal, Instant from, Instant through, String resource) {
        ArrayList<GovernanceAuditEntry> entries = collect(principal, from, through, Collectors.filtering(
                entry -> resource == null || resource.equals(entry.resourcePath()),
                Collectors.toCollection(ArrayList::new)));
        entries.sort(Comparator.comparing(GovernanceAuditEntry::timestamp).reversed()
                .thenComparing(GovernanceAuditEntry::id, Comparator.reverseOrder()));
        return List.copyOf(entries);
    }

    private <A, R> R collect(String principal, Instant from, Instant through,
            Collector<GovernanceAuditEntry, A, R> collector) {
        var query = new AuditEventQuery(principal, null, from, through, Integer.MAX_VALUE);
        return writer.collect(query, Collectors.flatMapping(event -> decode(event).stream(), collector));
    }

    private static Optional<GovernanceAuditEntry> decode(AuditEvent event) {
        Map<String, String> properties = event.properties();
        if (!properties.containsKey(OPERATION) && !properties.containsKey(RESOURCE)) {
            return Optional.empty();
        }
        if (!properties.containsKey(OPERATION) || !properties.containsKey(RESOURCE)) {
            throw new IllegalStateException("Incomplete governance audit identity in Meta");
        }
        OperationType operationType;
        try {
            operationType = OperationType.valueOf(properties.get(OPERATION));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalStateException("Unknown governance audit operation in Meta", invalid);
        }
        String actor = event.principal() == null ? "" : event.principal();
        String resourcePath = properties.get(RESOURCE);
        Map<String, String> before = state(properties.get(BEFORE));
        Map<String, String> after = state(properties.get(AFTER));
        String details = properties.getOrDefault(DETAILS, "");
        return Optional.of(new GovernanceAuditEntry(entryId(event.eventId()), event.timestamp(), actor,
                operationType, resourcePath, before, after, details));
    }

    private static Map<String, String> state(String json) {
        if (json == null || json.isBlank()) return Map.of();
        try {
            Map<String, String> parsed = JsonMapperFactory.shared().readValue(json, MAP);
            return parsed == null ? Map.of() : Map.copyOf(parsed);
        } catch (IOException failure) {
            throw new IllegalStateException("Malformed governance audit state", failure);
        }
    }

    static AuditEventType eventType(OperationType operationType) {
        return switch (operationType) {
            case POLICY_CHANGE, QUALITY_RULE_CHANGE, LINEAGE_CHANGE, STORAGE_PROFILE_CHANGE ->
                    AuditEventType.CONFIG_CHANGED;
            case ACCESS_GRANT -> AuditEventType.ACCESS_GRANTED;
            case ACCESS_REVOKE -> AuditEventType.ROLE_REVOKED;
            case TAG_CHANGE -> AuditEventType.TABLE_ALTERED;
            case MASK_CHANGE -> AuditEventType.COLUMN_MASK_UPDATED;
            case QUALITY_CHECK_EXECUTION -> AuditEventType.QUERY_COMPLETED;
            case FILE_ACCESS -> AuditEventType.FILE_METADATA_READ;
            case MULTIMODAL_INFERENCE -> AuditEventType.TABLE_ACCESSED;
        };
    }

    private static long entryId(String eventId) {
        String prefix = Sha256Digests.sha256Hex(eventId).substring(0, 15);
        return Long.parseLong(prefix, 16);
    }
}
