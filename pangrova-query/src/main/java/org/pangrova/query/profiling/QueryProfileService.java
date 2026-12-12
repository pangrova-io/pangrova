package org.pangrova.query.profiling;

import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.query.audit.QueryAuditService;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.List;
import java.util.Optional;

/** Publishes query audit totals and measured Native task-attempt profiles. */
public final class QueryProfileService {

    private final QueryAuditService auditService;
    private final OperatorStatsSource operatorStats;

    public QueryProfileService(QueryAuditService auditService) {
        this(auditService, null);
    }

    /** Creates a profile service backed by real Coordinator operator telemetry. */
    public QueryProfileService(QueryAuditService auditService, OperatorStatsSource operatorStats) {
        this.auditService = auditService;
        this.operatorStats = operatorStats;
    }

    /** Retrieves a durable profile for the exact submitting principal. */
    public Optional<QueryProfile> getProfile(String queryId, String principal) {
        if (principal == null || principal.isBlank()) return Optional.empty();
        return auditService.findByQueryId(queryId, principal).map(this::buildProfile);
    }

    /** Observes the local query, or reads durable audit history when explicitly requested. */
    public Optional<QueryProfile> getVisibleProfile(String queryId, String principal, QueryStateMachine owner,
            boolean history) {
        if (owner != null && !owner.isOwnedBy(principal)) {
            return Optional.empty();
        }
        if (history) {
            return getProfile(queryId, principal);
        }
        return owner == null ? Optional.empty() : owner.terminalAudit().map(this::buildProfile);
    }

    private QueryProfile buildProfile(QueryAuditRecord record) {
        List<OperatorStatsSource.Attempt> attempts = operatorStats == null
                ? List.of() : operatorStats.attemptStats(record.queryId());
        var totals = new ProfileTotals(record.wallTimeMs(), record.nativeCpuTimeMs(),
                record.nativeSpilledBytes(), record.outputRows());
        return new QueryProfile(record.queryId(), record.sql(), record.success(),
                attempts, totals, !attempts.isEmpty(),
                operatorStats == null ? null : operatorStats.executionGraph(record.queryId()));
    }

    /** Structured query profile containing exact attempts and audit totals. */
    public record QueryProfile(
            String queryId,
            String sql,
            boolean success,
            List<OperatorStatsSource.Attempt> attempts,
            ProfileTotals totals,
            boolean telemetryAvailable,
            OperatorStatsSource.ExecutionGraph executionGraph) {
        public QueryProfile {
            attempts = List.copyOf(attempts);
        }
    }

    /**
     * Query totals the Coordinator proved. An absent counter was never measured: Native totals cover only the
     * attempt telemetry retained for this query, and a quantity with no provable source is absent by design.
     */
    public record ProfileTotals(
            long wallTimeMs,
            Long nativeCpuTimeMs,
            Long nativeSpilledBytes,
            Long outputRows) {}
}
