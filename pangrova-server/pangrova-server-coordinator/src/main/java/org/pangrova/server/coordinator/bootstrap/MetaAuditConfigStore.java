package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.governance.api.audit.GovernanceAuditEntry;
import org.pangrova.governance.api.audit.GovernanceAuditTrail;
import org.pangrova.governance.api.classification.AuditConfigStore;
import org.pangrova.governance.api.enums.OperationType;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Detailed-audit state derived from durable Meta governance audit events, not process memory. */
final class MetaAuditConfigStore implements AuditConfigStore {
    private static final String DETAILED_AUDIT = "detailed_audit";

    private final GovernanceAuditTrail audit;

    MetaAuditConfigStore(GovernanceAuditTrail audit) {
        this.audit = Objects.requireNonNull(audit, "Durable Meta governance audit is required");
    }

    @Override
    public void enableDetailedAudit(String catalog, String schema, String table) {
        transition(catalog, schema, table, true);
    }

    @Override
    public void disableDetailedAudit(String catalog, String schema, String table) {
        transition(catalog, schema, table, false);
    }

    @Override
    public boolean isDetailedAuditEnabled(String catalog, String schema, String table) {
        return current(entries(catalog, schema, table));
    }

    private void transition(String catalog, String schema, String table, boolean enabled) {
        String path = resource(catalog, schema, table);
        List<GovernanceAuditEntry> history = entries(catalog, schema, table);
        boolean previous = current(history);
        if (previous == enabled) return;
        Instant timestamp = history.isEmpty() ? Instant.EPOCH
                : history.get(0).timestamp().plusNanos(1_000);
        String operationId = "audit-config:" + path + ":" + previous + "->" + enabled + ":" + history.size();
        audit.recordOnce(operationId, timestamp, "system", OperationType.POLICY_CHANGE, path,
                Map.of(DETAILED_AUDIT, Boolean.toString(previous)),
                Map.of(DETAILED_AUDIT, Boolean.toString(enabled)),
                enabled ? "Enabled detailed audit" : "Disabled detailed audit");
    }

    private boolean current(List<GovernanceAuditEntry> history) {
        for (GovernanceAuditEntry entry : history) {
            String value = entry.afterState().get(DETAILED_AUDIT);
            if (value != null) return Boolean.parseBoolean(value);
        }
        return false;
    }

    private List<GovernanceAuditEntry> entries(String catalog, String schema, String table) {
        return audit.getEntriesForResource(resource(catalog, schema, table)).stream()
                .filter(entry -> entry.operationType() == OperationType.POLICY_CHANGE)
                .filter(entry -> entry.afterState().containsKey(DETAILED_AUDIT))
                .toList();
    }

    private static String resource(String catalog, String schema, String table) {
        Objects.requireNonNull(catalog, "catalog must not be null");
        Objects.requireNonNull(schema, "schema must not be null");
        Objects.requireNonNull(table, "table must not be null");
        return catalog + "." + schema + "." + table;
    }
}
