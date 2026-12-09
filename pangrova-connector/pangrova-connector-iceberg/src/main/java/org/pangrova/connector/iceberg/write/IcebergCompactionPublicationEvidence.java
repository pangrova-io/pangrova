package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.SnapshotSummary;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;

import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;

/**
 * Immutable evidence for one Iceberg SDK REPLACE, derived from the already
 * admitted settlement sequence. This records no new Worker or publication
 * authority, and retains only one cursor, counters and a running digest.
 */
final class IcebergCompactionPublicationEvidence {
    static final String PROPERTY = "pangrova.compaction.settlement-sha256";

    private final MessageDigest digest = Sha256Digests.sha256();
    private Optional<CompactionPlanPage.Cursor> next;
    private long pages;
    private long inputs;
    private long outputs;

    IcebergCompactionPublicationEvidence(CompactionPlan plan) {
        next = Optional.of(CompactionPlanPage.Cursor.start(plan));
        frame("pangrova-iceberg-compaction-settlement-v1", plan.identity().admissionSha256());
    }

    void accept(CompactionMaintenance.Settlement settlement) {
        var page = settlement.page();
        var receipts = settlement.receipts();
        if (next.isEmpty() || !next.orElseThrow().equals(page.cursor())
                || receipts.size() != page.groups().size()) {
            throw new IllegalStateException("Iceberg publication requires the exact ordered settlement sequence");
        }
        frame(Long.toString(page.cursor().ordinal()), page.cursor().token().orElse(null),
                page.next().map(cursor -> Long.toString(cursor.ordinal())).orElse(null),
                page.next().flatMap(CompactionPlanPage.Cursor::token).orElse(null),
                Integer.toString(page.groups().size()));
        for (int index = 0; index < page.groups().size(); index++) {
            var group = page.groups().get(index);
            var receipt = receipts.get(index);
            frame(Long.toString(group.ordinal()), group.scope().layoutFingerprint(),
                    group.scope().partitionFingerprint(), Integer.toString(group.scope().bucket().orElse(-1)),
                    group.inputInventorySha256(), group.inputReference(), Integer.toString(group.inputFiles()),
                    Long.toString(group.inputBytes()), Long.toString(group.workingSetBytes()),
                    receipt.identity().attemptId().toString(), receipt.outputInventorySha256(),
                    receipt.receiptReference(), Integer.toString(receipt.outputFiles()),
                    Long.toString(receipt.outputBytes()));
            inputs = Math.addExact(inputs, group.inputFiles());
            outputs = Math.addExact(outputs, receipt.outputFiles());
        }
        pages = Math.incrementExact(pages);
        next = page.next();
    }

    Result finish() {
        if (pages == 0 || next.isPresent()) {
            throw new IllegalStateException("Iceberg publication requires a complete original settlement sequence");
        }
        frame(Long.toString(pages));
        return new Result(HexFormat.of().formatHex(digest.digest()), inputs, outputs);
    }

    private void frame(String... values) {
        for (String value : values) {
            Sha256Digests.updateUtf8Frame(digest, value);
        }
    }

    record Result(String sha256, long inputs, long outputs) {
        void requireInventory(long inputFiles, long outputFiles) {
            if (inputs != inputFiles || outputs != outputFiles) {
                throw new IllegalStateException("Iceberg publication inventory differs from its exact settlements");
            }
        }

        CompactionMaintenance.Publication replay(Map<String, String> summary) {
            if (!sha256.equals(summary.get(PROPERTY))) {
                throw new IllegalStateException("Iceberg SDK publication differs from its original settlements");
            }
            long replaced = count(summary, SnapshotSummary.DELETED_FILES_PROP, inputs);
            long added = count(summary, SnapshotSummary.ADDED_FILES_PROP, outputs);
            requireInventory(replaced, added);
            return new CompactionMaintenance.Publication(replaced, added, true);
        }

        private static long count(Map<String, String> summary, String key, long expected) {
            String value = summary.get(key);
            // The official SDK omits an unchanged zero counter. Only the
            // exact original zero-output settlement permits that omission.
            if (value == null && expected == 0) return 0;
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException unavailable) {
                throw new IllegalStateException("Original Iceberg REPLACE file count is unavailable", unavailable);
            }
        }
    }
}
