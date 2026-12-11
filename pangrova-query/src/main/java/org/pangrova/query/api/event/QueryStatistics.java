package org.pangrova.query.api.event;

import org.pangrova.common.api.annotation.Experimental;

/**
 * Aggregate per-query execution metrics carried by {@link QueryCompletedEvent}.
 *
 * <p>Each counter is proven or absent. A listener receives {@code null} when the Coordinator did not
 * measure that quantity, and must record absence rather than a substitute: {@code 0} asserts that the
 * query consumed no CPU, produced no rows, and moved no bytes, which is a measurement the audit trail
 * cannot recover once written. Only {@code wallTimeMillis} is always available, because admission and
 * terminal publication are both Coordinator-owned instants.</p>
 *
 * @param wallTimeMillis end-to-end wall time from admission to terminal state
 * @param cpuTimeMillis  CPU time summed over the Native attempt reports the Coordinator retained, or null
 *                       when it retained none for this query
 * @param totalRows      rows a connector commit published, or null when no commit counted them
 * @param totalBytes     bytes the query processed; no provable query-level source exists, so it is null
 */
@Experimental
public record QueryStatistics(
        long wallTimeMillis,
        Long cpuTimeMillis,
        Long totalRows,
        Long totalBytes) {

    /**
     * Builds the statistics a Coordinator can prove when only its own admission timing exists.
     *
     * @param wallTimeMillis end-to-end wall time
     * @return statistics whose resource and volume counters are absent
     */
    public static QueryStatistics wallTimeOnly(long wallTimeMillis) {
        return new QueryStatistics(wallTimeMillis, null, null, null);
    }

    /**
     * Builds the statistics a Coordinator can prove at terminal publication: its own wall time, the CPU of
     * the Native attempt reports it retained, and the rows a connector commit published.
     *
     * @param wallTimeMillis end-to-end wall time
     * @param nativeCpuTimeMillis CPU time over retained Native attempt reports, or null when none were retained
     * @param committedRows rows the connector commit published, or null when no commit counted them
     * @return statistics whose byte counter is absent
     */
    public static QueryStatistics coordinatorFacts(long wallTimeMillis, Long nativeCpuTimeMillis,
            Long committedRows) {
        return new QueryStatistics(wallTimeMillis, nativeCpuTimeMillis, committedRows, null);
    }
}
