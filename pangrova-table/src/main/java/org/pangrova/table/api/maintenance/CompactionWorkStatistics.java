package org.pangrova.table.api.maintenance;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;

import java.util.List;
import java.util.Objects;

/**
 * Read-only progress measurements of settled compaction staging, not publication metrics.
 * The estimated inputs are kept separate from actual staged candidate outputs. Neither implies
 * that files have been replaced, a catalog pointer advanced, or old objects can be reclaimed.
 */
@Experimental
public record CompactionWorkStatistics(long pages, long groups, long estimatedInputFiles,
        long estimatedInputBytes, long largestEstimatedWorkingSetBytes, long stagedOutputFiles,
        long stagedOutputBytes) {

    public CompactionWorkStatistics {
        if (pages < 0 || groups < 0 || estimatedInputFiles < 0 || estimatedInputBytes < 0
                || largestEstimatedWorkingSetBytes < 0 || stagedOutputFiles < 0 || stagedOutputBytes < 0) {
            throw new IllegalArgumentException("Compaction work counts and byte measurements must be nonnegative");
        }
    }

    public static CompactionWorkStatistics empty() {
        return new CompactionWorkStatistics(0, 0, 0, 0, 0, 0, 0);
    }

    // Only invoked on State's already canonicalized, durably settled receipt list.
    static CompactionWorkStatistics measure(CompactionPlanPage page, List<CompactionStage.Receipt> receipts) {
        long inputs = 0;
        long bytes = 0;
        long largestWorkingSet = 0;
        for (var group : page.groups()) {
            inputs = Math.addExact(inputs, group.inputFiles());
            bytes = Math.addExact(bytes, group.inputBytes());
            largestWorkingSet = Math.max(largestWorkingSet, group.workingSetBytes());
        }
        long outputs = 0;
        long outputBytes = 0;
        for (var receipt : receipts) {
            outputs = Math.addExact(outputs, receipt.outputFiles());
            outputBytes = Math.addExact(outputBytes, receipt.outputBytes());
        }
        return new CompactionWorkStatistics(1, page.groups().size(), inputs, bytes, largestWorkingSet,
                outputs, outputBytes);
    }

    /**
     * Combines measurements of disjoint settled pages without retaining their groups or receipts.
     * The caller enumerates each settled page once, not each acknowledgement. Working set is the
     * largest single-group estimate, not a sum or an observed peak for concurrent workers.
     */
    public CompactionWorkStatistics plus(CompactionWorkStatistics other) {
        Objects.requireNonNull(other, "other");
        return new CompactionWorkStatistics(Math.addExact(pages, other.pages), Math.addExact(groups, other.groups),
                Math.addExact(estimatedInputFiles, other.estimatedInputFiles),
                Math.addExact(estimatedInputBytes, other.estimatedInputBytes),
                Math.max(largestEstimatedWorkingSetBytes, other.largestEstimatedWorkingSetBytes),
                Math.addExact(stagedOutputFiles, other.stagedOutputFiles),
                Math.addExact(stagedOutputBytes, other.stagedOutputBytes));
    }
}
