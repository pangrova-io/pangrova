package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;

import java.security.MessageDigest;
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
        NativeDatasetScanPage firstPage = null;
        int scanned = 0;
        long seenRows = 0;
        do {
            budget.check((long) scanned + 1);
            int limit = Math.min(PAGE_SIZE, budget.remainingSplits() - scanned);
            var page = scanner.scan(after, limit);
            if (page.partitions().size() > limit) throw new IllegalStateException("Blob scan exceeds its page grant");
            scanned += page.partitions().size();
            budget.check(scanned);
            if (firstPage == null) {
                firstPage = page;
            } else {
                requireSameManifest(firstPage, page);
            }
            requireCoverage(page, scanned);
            Located selected = null;
            long previous = after.orElse(-1);
            for (var part : page.partitions()) {
                requireAppendOnly(part, previous, expectedRows - seenRows);
                if (stableRowId >= seenRows && stableRowId - seenRows < part.physicalRows()) {
                    selected = new Located(page, part, Math.toIntExact(stableRowId - seenRows));
                }
                seenRows += part.physicalRows();
                previous = part.id();
            }
            after = page.nextAfter();
            if (after.isEmpty() ? seenRows != expectedRows : seenRows >= expectedRows) {
                throw new IllegalArgumentException("Blob scan differs from its accepted row count");
            }
            if (selected != null) return selected;
        } while (after.isPresent());
        throw new IllegalArgumentException("Stable Blob row is absent from the accepted manifest");
    }

    private static void requireAppendOnly(NativeDatasetScanPage.Partition part, long previous, long remainingRows) {
        if (part.id() <= previous || part.physicalRows() <= 0 || part.physicalRows() > remainingRows
                || part.visibleRows().orElse(part.physicalRows()) != part.physicalRows()) {
            throw new IllegalArgumentException("Blob window requires ordered append-only partitions");
        }
    }

    private static void requireSameManifest(NativeDatasetScanPage first, NativeDatasetScanPage next) {
        if (first.version() != next.version() || first.totalPartitions() != next.totalPartitions()
                || !MessageDigest.isEqual(first.manifestSha256(), next.manifestSha256())
                || !MessageDigest.isEqual(first.schemaFingerprint(), next.schemaFingerprint())
                || !MessageDigest.isEqual(first.serializedCatalogBinding(), next.serializedCatalogBinding())) {
            throw new IllegalArgumentException("Blob scan manifest changed between pages");
        }
    }

    private static void requireCoverage(NativeDatasetScanPage page, int scanned) {
        if (page.nextAfter().isPresent() ? scanned >= page.totalPartitions() : scanned != page.totalPartitions()) {
            throw new IllegalArgumentException("Blob scan omits or duplicates manifest partitions");
        }
    }
}
