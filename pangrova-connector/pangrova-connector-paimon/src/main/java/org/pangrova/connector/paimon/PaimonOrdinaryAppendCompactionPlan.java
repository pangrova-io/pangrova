package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ScanMode;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.paimon.enums.PaimonCompactionPlanAlgorithm;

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
 * One bounded ordinary append cohort for both fixed and unbucketed layouts.
 * The original manifest closure bounds and independently reconciles the official SDK scan.
 * Public SDK options define the candidate policy; stable tie-breaks make each group identical
 * in independent Coordinator and Worker processes. The official SDK owns the actual rewrite.
 */
final class PaimonOrdinaryAppendCompactionPlan {
    private static final int MAX_PLANNING_FILES = 16_384;
    private static final Comparator<Layout> LAYOUT_ORDER = (a, b) -> {
        int result = Arrays.compareUnsigned(a.partition().toBytes(), b.partition().toBytes());
        return result == 0 ? Integer.compare(a.bucket(), b.bucket()) : result;
    };
    private static final Comparator<DataFileMeta> FILE_ORDER = Comparator
            .comparingLong(DataFileMeta::minSequenceNumber).thenComparing(DataFileMeta::fileName);
    private static final Comparator<DataFileMeta> PACK_ORDER = Comparator
            .comparingLong(DataFileMeta::fileSize).thenComparing(FILE_ORDER);

    private PaimonOrdinaryAppendCompactionPlan() {}

    private record Layout(BinaryRow partition, int bucket) {
        Layout {
            partition = partition.copy();
        }
    }

    record Planned(List<PaimonCompactionInputGroup> groups, PaimonManifestClosure.Selection physical) {}

    static Planned plan(FileStoreTable table, Snapshot snapshot,
            PaimonCompactionPlanAlgorithm algorithm, CompactionPlan.Budget spiBudget,
            PaimonCompactionGroupBudget physicalBudget, Runnable checkpoint) {
        if ((table.bucketMode() != BucketMode.HASH_FIXED && table.bucketMode() != BucketMode.BUCKET_UNAWARE)
                || (algorithm == PaimonCompactionPlanAlgorithm.FIXED_SEQUENCE
                        && table.bucketMode() != BucketMode.HASH_FIXED)
                || !table.primaryKeys().isEmpty()
                || snapshot.schemaId() != table.schema().id()
                || !PaimonManifestClosure.ordinaryCompaction(table.coreOptions())) {
            throw new UnsupportedOperationException("Paimon planning requires ordinary stable append layouts");
        }
        try {
            return scan(table, snapshot, algorithm, spiBudget, physicalBudget, checkpoint);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot reconstruct original Paimon append inventory", failure);
        }
    }

    static int maximumPlanningFiles(FileStoreTable table) {
        return Math.min(MAX_PLANNING_FILES, table.coreOptions().compactionFileNumLimit());
    }

    static PaimonManifestClosure.Budget manifestBudget(int limit) {
        var maximum = PaimonManifestClosure.Budget.maximum();
        return new PaimonManifestClosure.Budget(maximum.metadataBytes(), maximum.metadataOpens(),
                Math.min(maximum.records(), Math.multiplyExact(limit, 4)),
                maximum.uniqueObjects(), maximum.pathBytes());
    }

    private static Planned scan(FileStoreTable table, Snapshot snapshot,
            PaimonCompactionPlanAlgorithm algorithm, CompactionPlan.Budget spiBudget,
            PaimonCompactionGroupBudget physicalBudget, Runnable checkpoint)
            throws IOException {
        int limit = maximumPlanningFiles(table);
        var budget = manifestBudget(limit);
        var selection = switch (snapshot.commitKind()) {
            case APPEND -> table.fileIO() instanceof PaimonSharedObjectFileIO
                    && !PaimonSnapshotCommitPolicy.markedCompactionHistory(snapshot)
                    ? PaimonManifestClosure.inspectAppendSelection(table, snapshot, table.fileIO(), budget, checkpoint)
                    : PaimonManifestClosure.inspectAppendCompactedBase(
                            table, snapshot, table.fileIO(), budget, checkpoint);
            case COMPACT -> PaimonManifestClosure.inspectCompactionSelection(table, snapshot, table.fileIO(),
                    budget, checkpoint);
            default -> throw new UnsupportedOperationException("Unsupported Paimon append parent");
        };
        if (selection.dataFiles().size() > limit) {
            throw new UnsupportedOperationException("Paimon plan exceeds one bounded SDK planning batch");
        }
        var remaining = new HashMap<>(selection.dataFiles());
        var groups = new TreeMap<Layout, List<DataFileMeta>>(LAYOUT_ORDER);
        var entries = table.store().newScan().withSnapshot(snapshot).withKind(ScanMode.ALL).readFileIterator();
        while (entries.hasNext()) {
            checkpoint.run();
            var entry = entries.next();
            if (entry.kind() != FileKind.ADD
                    || !PaimonCompactionStageMessage.ordinaryLayout(table, entry.bucket(), entry.totalBuckets())) {
                throw new IOException("Paimon SDK scan does not match its stable original bucket layout");
            }
            var descriptor = PaimonCompactionMaintenance.buildDataFile(table, entry.partition(),
                    entry.bucket(), entry.totalBuckets(), entry.file());
            if (!descriptor.equals(remaining.remove(descriptor.uri()))) {
                throw new IOException("Paimon SDK scan differs from original manifest inventory");
            }
            groups.computeIfAbsent(new Layout(entry.partition(), entry.bucket()), ignored -> new ArrayList<>())
                    .add(entry.file());
        }
        if (!remaining.isEmpty()) {
            throw new IOException("Paimon SDK scan did not cover original manifest inventory");
        }
        if (algorithm == PaimonCompactionPlanAlgorithm.FIXED_SEQUENCE) {
            var result = new ArrayList<PaimonCompactionInputGroup>();
            for (var entry : groups.entrySet()) {
                checkpoint.run();
                var layout = entry.getKey();
                result.addAll(PaimonFixedSequenceCompaction.groups(table, layout.partition(), layout.bucket(),
                        entry.getValue(), spiBudget, physicalBudget, PaimonCompactionCheckpoint.progress(checkpoint)));
            }
            return new Planned(List.copyOf(result), selection);
        }
        return new Planned(table.bucketMode() == BucketMode.HASH_FIXED
                ? fixedGroups(table, groups, checkpoint) : unbucketedGroups(table, groups, checkpoint), selection);
    }

    private static List<PaimonCompactionInputGroup> fixedGroups(FileStoreTable table,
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
    /** Same ordinary append eligibility and public size policy as SDK 2.1.1, with total tie-breaks. */
    private static List<PaimonCompactionInputGroup> unbucketedGroups(FileStoreTable table,
            Map<Layout, List<DataFileMeta>> groups, Runnable checkpoint) {
        var result = new ArrayList<PaimonCompactionInputGroup>();
        var options = table.coreOptions();
        for (var entry : groups.entrySet()) {
            checkpoint.run();
            var eligible = entry.getValue().stream()
                    .filter(file -> file.fileSize() < options.compactionFileSize(false)).sorted(PACK_ORDER).toList();
            pack(entry.getKey(), eligible, options, result, checkpoint);
        }
        checkpoint.run();
        return List.copyOf(result);
    }

    private static void pack(Layout layout, List<DataFileMeta> eligible, org.apache.paimon.CoreOptions options,
            List<PaimonCompactionInputGroup> result, Runnable checkpoint) {
        var bin = new ArrayList<DataFileMeta>();
        long weight = 0;
        long threshold = Math.multiplyExact(options.targetFileSize(false), 2);
        for (var file : eligible) {
            checkpoint.run();
            if (bin.size() >= PaimonCompactionStageMessage.MAX_FILES) {
                throw new UnsupportedOperationException("Paimon unbucketed group exceeds its qualified input bound");
            }
            bin.add(file);
            weight = Math.addExact(weight, Math.addExact(file.fileSize(), options.splitOpenFileCost()));
            if (bin.size() > 1 && weight >= threshold) {
                emit(layout, bin, result);
                bin.clear();
                weight = 0;
            }
        }
        if (bin.size() >= Math.max(2, options.compactionMinFileNum())) {
            emit(layout, bin, result);
        }
    }

    private static void emit(Layout layout, List<DataFileMeta> bin, List<PaimonCompactionInputGroup> result) {
        // AppendCompactTask reads in the supplied order and begins its sequence at the
        // first original file. Use the same deterministic order across each process.
        result.add(new PaimonCompactionInputGroup(layout.partition(), 0, -1, bin));
    }
}
