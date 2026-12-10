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
 * @param cpuTimeMillis  aggregate CPU time across stages, or null when the engine did not measure it
 * @param totalRows      rows the query delivered, or null while delivery is not counted here
 * @param totalBytes     bytes the query processed, or null while processing is not counted here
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
     * Builds the statistics a Coordinator can prove for a query whose commit published counted rows.
     *
     * @param wallTimeMillis end-to-end wall time
     * @param committedRows rows the connector commit published, or null when the commit cannot count them
     * @return statistics whose CPU and byte counters are absent
     */
    public static QueryStatistics wallTimeAndCommittedRows(long wallTimeMillis, Long committedRows) {
        return new QueryStatistics(wallTimeMillis, null, committedRows, null);
    }
}
