package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;

import java.util.OptionalLong;

/** Finds a candidate in an exact append-only manifest; Native still proves the stable row ID. */
final class RetainedBlobPartitionLookup {
    private static final int PAGE_SIZE = 256;

    private RetainedBlobPartitionLookup() {}

    @FunctionalInterface
    interface Scanner {
        NativeDatasetScanPage scan(OptionalLong after, int limit);
    }

    record Located(NativeDatasetScanPage page, NativeDatasetScanPage.Partition partition, int offset) {}

    static Located locate(long stableRowId, long expectedRows, SplitPlanningBudget budget, Scanner scanner) {
        if (stableRowId < 0 || stableRowId >= expectedRows) {
            throw new IllegalArgumentException("Unknown stable Blob row");
        }
        var after = OptionalLong.empty();
        int scanned = 0;
        long remaining = stableRowId;
        do {
            budget.check((long) scanned + 1);
            int limit = Math.min(PAGE_SIZE, budget.remainingSplits() - scanned);
            var page = scanner.scan(after, limit);
            if (page.partitions().size() > limit) throw new IllegalStateException("Blob scan exceeds its page grant");
            scanned += page.partitions().size();
            budget.check(scanned);
            for (var part : page.partitions()) {
                if (part.physicalRows() <= 0 || part.physicalRows() > expectedRows
                        || part.visibleRows().orElse(part.physicalRows()) != part.physicalRows()) {
                    throw new IllegalArgumentException("Blob window requires an append-only partition");
                }
                if (remaining < part.physicalRows()) return new Located(page, part, Math.toIntExact(remaining));
                remaining -= part.physicalRows();
            }
            after = page.nextAfter();
        } while (after.isPresent());
        throw new IllegalArgumentException("Stable Blob row is absent from the accepted manifest");
    }
}
