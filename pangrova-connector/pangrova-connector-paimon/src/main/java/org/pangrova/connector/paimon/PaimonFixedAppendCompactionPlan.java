package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ScanMode;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * One bounded ordinary fixed-bucket append cohort. The official Writer compacts
 * a whole physical bucket; never combine different buckets into AppendCompactTask.
 * The independent bounded manifest closure limits inventory before SDK scan materializes it.
 */
final class PaimonFixedAppendCompactionPlan {
    private static final int MAX_PLANNING_FILES = 16_384;
    private static final Comparator<Layout> LAYOUT_ORDER = (a, b) -> {
        int result = Arrays.compareUnsigned(a.partition().toBytes(), b.partition().toBytes());
        return result == 0 ? Integer.compare(a.bucket(), b.bucket()) : result;
    };
    private static final Comparator<DataFileMeta> FILE_ORDER = Comparator
            .comparingLong(DataFileMeta::minSequenceNumber).thenComparing(DataFileMeta::fileName);

    private PaimonFixedAppendCompactionPlan() {}

    private record Layout(BinaryRow partition, int bucket) {
        Layout {
            partition = partition.copy();
        }
    }

    static List<PaimonCompactionInputGroup> plan(FileStoreTable table, Snapshot snapshot, Runnable checkpoint) {
        if (table.bucketMode() != BucketMode.HASH_FIXED || !table.primaryKeys().isEmpty()
                || snapshot.schemaId() != table.schema().id()
                || !PaimonManifestClosure.ordinaryCompaction(table.coreOptions())) {
            throw new UnsupportedOperationException("Paimon fixed planning requires ordinary stable append buckets");
        }
        try {
            return scan(table, snapshot, checkpoint);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot reconstruct fixed Paimon append buckets", failure);
        }
    }

    private static List<PaimonCompactionInputGroup> scan(FileStoreTable table, Snapshot snapshot, Runnable checkpoint)
            throws IOException {
        var maximum = PaimonManifestClosure.Budget.maximum();
        int limit = Math.min(MAX_PLANNING_FILES, table.coreOptions().compactionFileNumLimit());
        var budget = new PaimonManifestClosure.Budget(maximum.metadataBytes(), maximum.metadataOpens(),
                Math.min(maximum.records(), Math.multiplyExact(limit, 4)),
                maximum.uniqueObjects(), maximum.pathBytes());
        var selection = switch (snapshot.commitKind()) {
            case APPEND -> PaimonManifestClosure.inspectAppendCompactedBase(table, snapshot, table.fileIO(),
                    budget, checkpoint);
            case COMPACT -> PaimonManifestClosure.inspectCompactionSelection(table, snapshot, table.fileIO(),
                    budget, checkpoint);
            default -> throw new UnsupportedOperationException("Unsupported fixed Paimon append parent");
        };
        if (selection.dataFiles().size() > limit) {
            throw new UnsupportedOperationException("Fixed Paimon plan exceeds one bounded SDK planning batch");
        }
        var remaining = new HashMap<>(selection.dataFiles());
        var groups = new TreeMap<Layout, List<DataFileMeta>>(LAYOUT_ORDER);
        var entries = table.store().newScan().withSnapshot(snapshot).withKind(ScanMode.ALL).readFileIterator();
        while (entries.hasNext()) {
            checkpoint.run();
            var entry = entries.next();
            if (entry.kind() != FileKind.ADD
                    || !PaimonCompactionStageMessage.ordinaryLayout(table, entry.bucket(), entry.totalBuckets())) {
                throw new IOException("Paimon fixed SDK scan does not match its stable original bucket layout");
            }
            var descriptor = PaimonCompactionMaintenance.buildDataFile(table, entry.partition(),
                    entry.bucket(), entry.totalBuckets(), entry.file());
            if (!descriptor.equals(remaining.remove(descriptor.uri()))) {
                throw new IOException("Paimon fixed SDK scan differs from original manifest inventory");
            }
            groups.computeIfAbsent(new Layout(entry.partition(), entry.bucket()), ignored -> new ArrayList<>())
                    .add(entry.file());
        }
        if (!remaining.isEmpty()) {
            throw new IOException("Paimon fixed SDK scan did not cover original manifest inventory");
        }
        return selected(table, groups, checkpoint);
    }

    private static List<PaimonCompactionInputGroup> selected(FileStoreTable table,
            Map<Layout, List<DataFileMeta>> groups, Runnable checkpoint) {
        var result = new ArrayList<PaimonCompactionInputGroup>();
        for (var entry : groups.entrySet()) {
            checkpoint.run();
            var files = entry.getValue();
            if (files.size() < 2) continue;
            long bytes = files.stream().mapToLong(DataFileMeta::fileSize).reduce(0, Math::addExact);
            if (files.size() > PaimonCompactionStageMessage.MAX_FILES
                    || bytes > table.coreOptions().compactionFileSize(false)) {
                // The fixed bucket writer may choose a subset of large inputs. Do not
                // claim no work or admit a physical subset without its exact SDK plan.
                throw new UnsupportedOperationException("Fixed Paimon append bucket exceeds one qualified group");
            }
            files.sort(FILE_ORDER);
            var layout = entry.getKey();
            result.add(new PaimonCompactionInputGroup(layout.partition(), layout.bucket(),
                    table.coreOptions().bucket(), files));
        }
        checkpoint.run();
        return List.copyOf(result);
    }
}
