package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** SDK conformance only: production fixed-bucket planning still admits bounded complete buckets. */
class PaimonFixedSegmentSdkTest {
    @TempDir java.nio.file.Path directory;

    @Test
    void disjointExactSegmentsInNonzeroBucketPreserveDuplicatesHistoryAndUntouchedObjects() throws Exception {
        var io = new LocalFileIO();
        var warehouse = new Path(directory.resolve("warehouse").toString());
        try (var catalog = new FileSystemCatalog(io, warehouse)) {
            var id = Identifier.create("db", "fixed_segments");
            var table = createTable(catalog, id, 5);
            var parent = table.snapshotManager().latestSnapshot();
            var original = PaimonManifestClosure.inspectAppendCompactedBase(table, parent, io,
                    PaimonManifestClosure.Budget.maximum(), () -> {});
            assertThat(original.dataFiles()).hasSize(10);
            var expected = counts(table);
            var originalOrder = sdkBucketStreams(table);
            assertThat(expected).hasSize(160);
            assertThat(expected.values()).containsOnly(2);
            var bucket = fixedBucket(table, parent);
            var partition = bucket.partition();
            var files = bucket.files();
            assertThat(files).hasSize(5);
            // Preserve both input ordinal and sequence boundaries. A size-sorted selection would not prove this.
            for (int i = 1; i < files.size(); i++) {
                assertThat(files.get(i).minSequenceNumber()).isEqualTo(files.get(i - 1).maxSequenceNumber() + 1);
            }
            var first = rewrite(table, parent, original, partition, files.subList(0, 2));
            var second = rewrite(table, parent, original, partition, files.subList(2, 4));
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(parent.id());
            try (var commit = table.newCommit("segment-local-commit")) {
                commit.commit(List.of(first.message(), second.message()));
            }
            var reopened = (FileStoreTable) catalog.getTable(id);
            var after = reopened.snapshotManager().latestSnapshot();
            var selection = PaimonManifestClosure.inspectCompactionSelection(reopened, after, io,
                    PaimonManifestClosure.Budget.maximum(), () -> {});
            var delta = PaimonCompactionDelta.inspect(parent, original, after, selection,
                    List.of(first.effect(), second.effect()), () -> {});
            assertThat(delta.removed()).hasSize(4).allMatch(file -> file.bucket() == 1);
            assertThat(delta.produced()).hasSize(2).allMatch(file -> file.bucket() == 1);
            assertThat(selection.dataFiles()).hasSize(8);
            var untouched = original.dataFiles().values().stream()
                    .filter(file -> !delta.removed().contains(file)).toList();
            assertThat(untouched).hasSize(6);
            assertThat(untouched).allSatisfy(file -> assertThat(selection.dataFiles().get(file.uri())).isEqualTo(file));
            assertThat(counts(reopened)).isEqualTo(expected);
            checkReadOrderAfterAppend(catalog, id, reopened, parent, after, originalOrder);
        }
    }

    @Test
    void nonAdjacentInputsRenumberAcrossUntouchedFixedBucketSequenceRange() throws Exception {
        var io = new LocalFileIO();
        var warehouse = new Path(directory.resolve("warehouse").toString());
        try (var catalog = new FileSystemCatalog(io, warehouse)) {
            var table = createTable(catalog, Identifier.create("db", "non_adjacent"), 3);
            var parent = table.snapshotManager().latestSnapshot();
            var bucket = fixedBucket(table, parent);
            var files = bucket.files();
            assertThat(files).hasSize(3);
            try (var spill = new IOManagerImpl(directory.resolve("sample-spill").toString());
                    var writer = table.newWrite("segment-local-sample")) {
                writer.withIOManager(spill);
                var append = (BaseAppendFileStoreWrite) writer.getWrite();
                var result = append.compactRewrite(bucket.partition(), 1, null, List.of(files.get(0), files.get(2)));
                assertThat(result).hasSize(1);
                var output = result.get(0);
                // Upstream starts at input zero and advances by row count, not by the second input's sequence.
                assertThat(output.rowCount()).isEqualTo(files.get(0).rowCount() + files.get(2).rowCount());
                assertThat(output.minSequenceNumber()).isEqualTo(files.get(0).minSequenceNumber());
                assertThat(output.maxSequenceNumber()).isEqualTo(files.get(1).maxSequenceNumber())
                        .isLessThan(files.get(2).minSequenceNumber());
            }
            // This is an ordinary private SDK draft observation, not a candidate for publication.
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(parent.id());
        }
    }

    private FileStoreTable createTable(FileSystemCatalog catalog, Identifier id, int batches) throws Exception {
        catalog.createDatabase("db", false);
        catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                .column("batch", DataTypes.INT()).option("bucket", "2").option("bucket-key", "id")
                .option("file.format", "parquet").option("write-only", "true").build(), false);
        var table = (FileStoreTable) catalog.getTable(id);
        for (int batch = 0; batch < batches; batch++) append(table, batch);
        return table;
    }

    private record FixedBucket(BinaryRow partition, List<DataFileMeta> files) {}

    private static FixedBucket fixedBucket(FileStoreTable table, Snapshot parent) throws Exception {
        var splits = table.copy(Map.of("scan.snapshot-id", Long.toString(parent.id())))
                .newReadBuilder().newScan().plan().splits().stream().map(DataSplit.class::cast)
                .filter(split -> split.bucket() == 1).toList();
        assertThat(splits).isNotEmpty();
        return new FixedBucket(splits.get(0).partition(), splits.stream().flatMap(split -> split.dataFiles().stream())
                .sorted(Comparator.comparingLong(DataFileMeta::minSequenceNumber)
                        .thenComparing(DataFileMeta::fileName)).toList());
    }

    private PaimonCompactionStageMessage.Verified rewrite(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.Selection original, BinaryRow partition, List<DataFileMeta> input) throws Exception {
        var layout = table.store().pathFactory().createDataFilePathFactory(partition, 1);
        var admitted = input.stream().map(file -> original.dataFiles().get(layout.toPath(file).toString())).toList();
        PaimonCompactionStageMessage.requireOriginalInputs(table, parent, admitted, partition, 1, 2, input);
        var budget = new PaimonCompactionGroupBudget(2, 16_000_000, 1, 16_000_000);
        assertThat(budget.measureInput(table.fileIO(), admitted, () -> {}).physicalObjects()).isEqualTo(2);
        try (var spill = new IOManagerImpl(directory.resolve("segment-spill").toString());
                var writer = table.newWrite("segment-local-stage")) {
            writer.withIOManager(spill);
            var append = (BaseAppendFileStoreWrite) writer.getWrite();
            var output = append.compactRewrite(partition, 1, null, input);
            assertThat(output).hasSize(1);
            assertThat(output.get(0).minSequenceNumber()).isEqualTo(input.get(0).minSequenceNumber());
            assertThat(output.get(0).maxSequenceNumber()).isEqualTo(input.get(1).maxSequenceNumber());
            // Match the ordinary no-DV SDK task envelope, with the actual fixed bucket and SDK-returned files.
            var message = new CommitMessageImpl(partition, 1, 2, DataIncrement.emptyIncrement(),
                    new CompactIncrement(input, output, List.of(), List.of(), List.of()));
            var encoded = PaimonCompactionStageMessage.encode(table, parent, admitted, message);
            assertThat(budget.measureOutput(table.fileIO(), encoded.produced(), () -> {}).physicalObjects()).isOne();
            return PaimonCompactionStageMessage.decode(table, parent, admitted, encoded.wire());
        }
    }

    private void append(FileStoreTable table, int batch) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var spill = new IOManagerImpl(directory.resolve("append-spill").toString());
                var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(spill);
            for (int id = 0; id < 32; id++) {
                writer.write(GenericRow.of(id, batch));
                writer.write(GenericRow.of(id, batch));
            }
            commit.commit(writer.prepareCommit());
        }
    }

    private record Value(int id, int batch) {}

    private void checkReadOrderAfterAppend(FileSystemCatalog catalog, Identifier id, FileStoreTable reopened,
            Snapshot parent, Snapshot compacted, Map<Integer, List<Value>> before) throws Exception {
        assertThat(before).containsOnlyKeys(0, 1);
        assertThat(sdkBucketStreams(reopened)).isEqualTo(before);
        append(reopened, 5);
        var extended = (FileStoreTable) catalog.getTable(id);
        var latest = sdkBucketStreams(extended);
        assertThat(latest.keySet()).isEqualTo(before.keySet());
        before.forEach((bucket, values) -> {
            var stream = latest.get(bucket);
            assertThat(stream.subList(0, values.size())).isEqualTo(values);
            var appended = values.stream().filter(value -> value.batch() == 0)
                    .map(value -> new Value(value.id(), 5)).toList();
            assertThat(stream.subList(values.size(), stream.size())).isEqualTo(appended);
        });
        for (long snapshot : List.of(parent.id(), compacted.id())) {
            var historical = extended.copy(Map.of("scan.snapshot-id", Long.toString(snapshot)));
            assertThat(sdkBucketStreams(historical)).isEqualTo(before);
        }
    }

    /** Compare actual SDK split/reader emission without sorting rows or file names. */
    private static Map<Integer, List<Value>> sdkBucketStreams(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        var result = new TreeMap<Integer, List<Value>>();
        for (var split : builder.newScan().plan().splits()) {
            int bucket = ((DataSplit) split).bucket();
            var stream = result.computeIfAbsent(bucket, ignored -> new ArrayList<>());
            try (var it = builder.newRead().createReader(split).toCloseableIterator()) {
                while (it.hasNext()) {
                    var row = it.next();
                    stream.add(new Value(row.getInt(0), row.getInt(1)));
                }
            }
        }
        return result;
    }

    private static Map<String, Integer> counts(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        var result = new TreeMap<String, Integer>();
        try (var it = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (it.hasNext()) {
                var row = it.next();
                result.merge(row.getInt(0) + ":" + row.getInt(1), 1, Integer::sum);
            }
        }
        return result;
    }
}
