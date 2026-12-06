package org.pangrova.streaming.cdc;

import java.util.List;
import java.util.Objects;

/**
 * Outcome of one distributed CDC stream recovery pass.
 *
 * @param streamsScanned total streams evaluated
 * @param orphanedReassigned streams reclaimed from dead coordinators
 * @param failedRecovered streams transitioned from FAILED back to RUNNING
 * @param inFlightTransactionsRecovered 2PC transactions reconciled across all streams
 * @param streamsFailed streams that could not be recovered
 * @param errors per-stream error descriptions
 */
public record CdcStreamRecoveryReport(
        int streamsScanned,
        int orphanedReassigned,
        int failedRecovered,
        int inFlightTransactionsRecovered,
        int streamsFailed,
        List<String> errors) {

    public CdcStreamRecoveryReport {
        if (streamsScanned < 0) {
            throw new IllegalArgumentException("streamsScanned must not be negative");
        }
        errors = errors != null ? List.copyOf(errors) : List.of();
    }

    /** Total recovery actions taken (reassignments + failed recoveries). */
    public int totalActions() {
        return orphanedReassigned + failedRecovered;
    }

    /** Whether the recovery pass found any work to do. */
    public boolean hadWork() {
        return totalActions() > 0 || inFlightTransactionsRecovered > 0;
    }

    /** Whether all streams were recovered without errors. */
    public boolean isClean() {
        return streamsFailed == 0 && errors.isEmpty();
    }
}
