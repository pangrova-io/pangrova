package org.pangrova.query.api.audit;

import org.pangrova.common.api.annotation.Experimental;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable record capturing what the Coordinator can prove about a completed query.
 * Used for audit trail persistence and post-hoc analysis.
 *
 * <p>A null counter means the quantity was never measured for this query, while 0 is a measurement of
 * genuinely empty work. An unmeasured quantity is therefore never reported as a zero the engine inferred.</p>
 *
 * <p>Fields prefixed {@code native} are measured over the Native attempt telemetry this Coordinator
 * retained, which is bounded in time and capacity: they describe the reports kept, not a claim that every
 * task of the query reported. A quantity with no provable source at all — pipeline-wide row and byte totals,
 * or peak memory across coexisting operators — is absent from this record rather than approximated.</p>
 */
@Experimental
public record QueryAuditRecord(
        String queryId,
        String userId,
        String sql,
        String tenantId,
        int stageCount,
        Long nativeAttemptCount,
        Long nativeCpuTimeMs,
        Long nativeSpilledBytes,
        Long outputRows,
        long wallTimeMs,
        Instant completedAt,
        boolean success
) {
    /**
     * Freezes identity, the measured wall time, the Coordinator's own stage registry and the output rows a
     * connector commit proved. Native quantities stay absent until retained attempt telemetry supplies them.
     */
    public static QueryAuditRecord terminal(String queryId, String principal, String sql, String tenantId,
            int measuredStageCount, Long commitProvenOutputRows, long wallTimeMs, Instant completedAt,
            boolean success) {
        return new QueryAuditRecord(queryId, Objects.requireNonNull(principal, "principal"), sql, tenantId,
                measuredStageCount, null, null, null, commitProvenOutputRows, wallTimeMs, completedAt, success);
    }

    /**
     * Records the sums the Coordinator proved from the Native attempt reports it still retained. Attempt
     * reduction stays with the profiling owner so this published record has no telemetry dependency, and peak
     * memory is deliberately absent: it is not summable across operators that coexist in one pipeline.
     */
    public QueryAuditRecord withNativeTelemetry(long retainedAttempts, long cpuTimeMs, long spilledBytes) {
        return new QueryAuditRecord(queryId, userId, sql, tenantId, stageCount, retainedAttempts,
                cpuTimeMs, spilledBytes, outputRows, wallTimeMs, completedAt, success);
    }
}
