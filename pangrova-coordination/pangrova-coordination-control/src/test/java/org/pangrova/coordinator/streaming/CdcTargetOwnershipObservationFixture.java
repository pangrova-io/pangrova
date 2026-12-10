package org.pangrova.coordinator.streaming;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.FixedBucketRowKeyExtractor;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.connector.api.write.ExactValueCoercion;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.cdc.CdcTargetKeyMatcher;
import org.pangrova.types.enums.PangrovaType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** Isolated SDK ownership evidence, never a production multi-partition MERGE or source ACK. */
final class CdcTargetOwnershipObservationFixture {

    private CdcTargetOwnershipObservationFixture() { }

    private record BucketOwner(BinaryRow partition, int bucket) {}

    private record PhysicalRow(String path, long position, int value) {}

    static void verify(Path warehouse, String bootstrap) throws Exception {
        var source = CdcDeclaredSourceObservationFixture.observe(bootstrap);
        verifyPaimon(warehouse.resolve("paimon"), source);
        verifyIceberg(warehouse.resolve("iceberg"), source);
    }

    private static Map<Long, List<CdcDeclaredSourceObservationFixture.ObservedChange>> groups(
            List<CdcDeclaredSourceObservationFixture.ObservedChange> source, List<Column> target) {
        Map<Long, List<CdcDeclaredSourceObservationFixture.ObservedChange>> groups = new LinkedHashMap<>();
        for (var change : source) {
            var matched = CdcTargetKeyMatcher.matchStableKey(change.key(), change.envelope(), target).orElseThrow();
            // The fixture's real SDK identifier is a required BIGINT id, not a guessed source key.
            long id = (Long) matched.get("id");
            var group = groups.computeIfAbsent(id, ignored -> new ArrayList<>());
            if (!group.isEmpty()) {
                var prior = group.get(group.size() - 1);
                assertThat(prior.sourcePartition()).isEqualTo(change.sourcePartition());
                assertThat(prior.offset()).isLessThan(change.offset());
            }
            group.add(change);
        }
        assertThat(groups).hasSize(3);
        assertThat(groups.values()).allSatisfy(group -> assertThat(group).hasSize(2));
        return groups;
    }

    private static void verifyPaimon(Path warehouse, List<CdcDeclaredSourceObservationFixture.ObservedChange> source)
            throws Exception {
        var options = new org.apache.paimon.options.Options();
        options.setString("warehouse", warehouse.toUri().toString());
        var context = CatalogContext.create(options);
        var id = Identifier.create("raw", "events");
        try (var catalog = CatalogFactory.createCatalog(context)) {
            catalog.createDatabase("raw", false);
            catalog.createTable(id, org.apache.paimon.schema.Schema.newBuilder()
                    .column("id", DataTypes.BIGINT()).column("value", DataTypes.INT()).primaryKey("id")
                    .option("bucket", "2").option("bucket-key", "id").option("file.format", "parquet").build(), false);
            var seed = (FileStoreTable) catalog.getTable(id);
            var builder = seed.newBatchWriteBuilder();
            try (var io = new IOManagerImpl(warehouse.resolve("seed-spill").toString());
                    var writer = builder.newWrite(); var commit = builder.newCommit()) {
                writer.withIOManager(io);
                writer.write(GenericRow.of(99L, 99));
                commit.commit(writer.prepareCommit());
            }
            var table = (FileStoreTable) catalog.getTable(id);
            long base = table.latestSnapshot().orElseThrow().id();
            assertThat(table.schema().numBuckets()).isEqualTo(2);
            assertThat(table.schema().partitionKeys()).isEmpty();
            var keyFields = table.schema().primaryKeysFields();
            assertThat(keyFields).singleElement().satisfies(field -> {
                assertThat(field.name()).isEqualTo("id");
                assertThat(field.type().getTypeRoot()).isEqualTo(org.apache.paimon.types.DataTypeRoot.BIGINT);
            });
            var target = keyFields.stream().map(field ->
                    new Column(field.name(), PangrovaType.BIGINT, OptionalInt.of(field.id()))).toList();
            var groups = groups(source, target);
            var owners = paimonOwners(table, groups);
            writePaimonOwners(warehouse, table, owners);
            try (var observer = CatalogFactory.createCatalog(context)) {
                var reopened = (FileStoreTable) observer.getTable(id);
                long current = reopened.latestSnapshot().orElseThrow().id();
                assertThat(current).isEqualTo(base + 1);
                assertThat(paimonRows(reopened, base)).isEqualTo(Map.of(99L, 99));
                assertThat(paimonRows(reopened, current)).isEqualTo(Map.of(99L, 99, 1L, 111, 3L, 113, 4L, 114));
            }
        }
    }

    private static Map<BucketOwner, List<GenericRow>> paimonOwners(FileStoreTable table,
            Map<Long, List<CdcDeclaredSourceObservationFixture.ObservedChange>> groups) {
        var extractor = new FixedBucketRowKeyExtractor(table.schema());
        Map<BucketOwner, List<GenericRow>> owners = new LinkedHashMap<>();
        Map<BucketOwner, Set<Integer>> sourcePartitions = new HashMap<>();
        Map<Long, BucketOwner> routeByKey = new HashMap<>();
        groups.forEach((id, group) -> {
            for (var change : group) {
                var event = change.envelope();
                var rows = event.operation() == CdcOperation.INSERT
                        ? List.of(paimonRow(id, event.after(), RowKind.INSERT))
                        : List.of(paimonRow(id, event.before(), RowKind.UPDATE_BEFORE),
                                paimonRow(id, event.after(), RowKind.UPDATE_AFTER));
                for (var row : rows) {
                    extractor.setRecord(row);
                    var owner = new BucketOwner(extractor.partition().copy(), extractor.bucket());
                    assertThat(extractor.trimmedPrimaryKey().getLong(0)).isEqualTo(id);
                    BucketOwner prior = routeByKey.putIfAbsent(id, owner);
                    assertThat(prior == null || prior.equals(owner)).isTrue();
                    owners.computeIfAbsent(owner, ignored -> new ArrayList<>()).add(row);
                    sourcePartitions.computeIfAbsent(owner, ignored -> new HashSet<>()).add(change.sourcePartition());
                }
            }
        });
        assertThat(owners).hasSize(2);
        assertThat(sourcePartitions.values()).anySatisfy(partitions -> assertThat(partitions).hasSize(2));
        assertThat(groups.entrySet()).anySatisfy(entry ->
                assertThat(entry.getValue().get(0).sourcePartition()).isNotEqualTo(routeByKey.get(entry.getKey()).bucket()));
        return owners;
    }

    private static GenericRow paimonRow(long id, CdcRow row, RowKind kind) {
        return GenericRow.ofKind(kind, id, ExactValueCoercion.toInt(row.get("value"), "value"));
    }

    private static void writePaimonOwners(Path warehouse, FileStoreTable table,
            Map<BucketOwner, List<GenericRow>> owners) throws Exception {
        var builder = table.newBatchWriteBuilder();
        var writers = new ArrayList<BatchTableWrite>();
        var messages = new ArrayList<CommitMessage>();
        try (var io = new IOManagerImpl(warehouse.resolve("bucket-spill").toString());
                var commit = builder.newCommit()) {
            try {
                for (var owner : owners.entrySet()) {
                    var writer = builder.newWrite().withIOManager(io);
                    writers.add(writer);
                    for (var row : owner.getValue()) {
                        writer.write(row);
                    }
                    var prepared = writer.prepareCommit();
                    assertThat(prepared).isNotEmpty().allSatisfy(message -> {
                        assertThat(message.partition()).isEqualTo(owner.getKey().partition());
                        assertThat(message.bucket()).isEqualTo(owner.getKey().bucket());
                    });
                    messages.addAll(prepared);
                }
                assertThat(writers).hasSize(2);
                assertThat(messages).hasSize(2);
                // The isolated SDK owns one writer per physical route and one commit for both.
                commit.commit(messages);
            } finally {
                for (var writer : writers) {
                    writer.close();
                }
            }
        }
    }

    private static Map<Long, Integer> paimonRows(FileStoreTable table, long snapshot) throws Exception {
        var builder = table.copy(Map.of("scan.snapshot-id", Long.toString(snapshot))).newReadBuilder();
        var result = new HashMap<Long, Integer>();
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                assertThat(result.put(row.getLong(0), row.getInt(1))).isNull();
            }
        }
        return Map.copyOf(result);
    }

    private static void verifyIceberg(Path warehouse, List<CdcDeclaredSourceObservationFixture.ObservedChange> source)
            throws Exception {
        var conf = new org.apache.hadoop.conf.Configuration();
        conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        conf.setBoolean("fs.file.impl.disable.cache", true);
        var tables = new HadoopTables(conf);
        String location = warehouse.toUri().toString();
        var schema = new org.apache.iceberg.Schema(List.of(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.required(2, "value", Types.IntegerType.get())), Set.of(1));
        var table = tables.create(schema, PartitionSpec.unpartitioned(), SortOrder.unsorted(),
                Map.of("format-version", "2"), location);
        assertThat(table.schema().identifierFieldNames()).containsExactly("id");
        var target = table.schema().identifierFieldIds().stream().map(table.schema()::findField).map(field -> {
            assertThat(field.isRequired()).isTrue();
            assertThat(field.type()).isEqualTo(Types.LongType.get());
            return new Column(field.name(), PangrovaType.BIGINT, OptionalInt.of(field.fieldId()));
        }).toList();
        var groups = groups(source, target);
        var initial = new TreeMap<Long, Integer>();
        initial.put(99L, 99);
        groups.forEach((id, group) -> initial.put(id, value(group.get(0).envelope().after())));
        table.newAppend().appendFile(icebergFile(table, initial, "seed")).commit();
        long base = table.currentSnapshot().snapshotId();
        var physical = physicalRows(table, base);
        var positions = new HashSet<PhysicalRow>();
        var after = new TreeMap<Long, Integer>();
        var deletes = new ArrayList<DeleteFile>();
        for (var group : groups.entrySet()) {
            var change = group.getValue().get(1);
            var old = physical.get(group.getKey());
            assertThat(old.value()).isEqualTo(value(change.envelope().before()));
            assertThat(positions.add(old)).isTrue();
            after.put(group.getKey(), value(change.envelope().after()));
            deletes.add(positionDelete(table, old, "owner-" + change.sourcePartition()));
        }
        assertThat(positions.stream().map(PhysicalRow::path).distinct()).hasSize(1);
        assertThat(positions.stream().map(PhysicalRow::position)).containsExactlyInAnyOrder(0L, 1L, 2L);
        var delta = table.newRowDelta().validateFromSnapshot(base).validateDataFilesExist(
                positions.stream().map(PhysicalRow::path).distinct().toList()).validateDeletedFiles()
                .validateNoConflictingDataFiles().validateNoConflictingDeleteFiles();
        deletes.forEach(delta::addDeletes);
        delta.addRows(icebergFile(table, after, "updates")).commit();
        var reopened = tables.load(location);
        long current = reopened.currentSnapshot().snapshotId();
        assertThat(reopened.currentSnapshot().parentId()).isEqualTo(base);
        assertThat(icebergRows(reopened, base)).isEqualTo(initial);
        after.put(99L, 99);
        assertThat(icebergRows(reopened, current)).isEqualTo(after);
    }

    private static int value(CdcRow row) {
        return ExactValueCoercion.toInt(row.get("value"), "value");
    }

    private static Map<Long, PhysicalRow> physicalRows(Table table, long base) throws Exception {
        var result = new HashMap<Long, PhysicalRow>();
        try (var tasks = table.newScan().useSnapshot(base).planFiles()) {
            for (var task : tasks) {
                assertThat(task.start()).isZero();
                assertThat(task.deletes()).isEmpty();
                try (var rows = Parquet.read(table.io().newInputFile(task.file().path().toString()))
                        .project(table.schema())
                        .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(table.schema(), fileSchema))
                        .<org.apache.iceberg.data.Record>build()) {
                    long index = 0;
                    for (var row : rows) {
                        assertThat(result.put((Long) row.getField("id"), new PhysicalRow(
                                task.file().path().toString(), index++, (Integer) row.getField("value")))).isNull();
                    }
                    assertThat(index).isEqualTo(task.file().recordCount());
                }
            }
        }
        return Map.copyOf(result);
    }

    private static DataFile icebergFile(Table table, Map<Long, Integer> rows, String name) throws Exception {
        var output = table.io().newOutputFile(table.location() + "/data/" + name + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).build();
        try (writer) {
            for (var row : new TreeMap<>(rows).entrySet()) {
                writer.write(GenericRecord.create(table.schema()).copy(
                        Map.of("id", row.getKey(), "value", row.getValue())));
            }
        }
        return writer.toDataFile();
    }

    private static DeleteFile positionDelete(Table table, PhysicalRow row, String name) throws Exception {
        var output = table.io().newOutputFile(table.location() + "/data/" + name + ".parquet");
        var writer = Parquet.writeDeletes(output).withSpec(table.spec())
                .metricsConfig(org.apache.iceberg.MetricsConfig.forPositionDelete())
                .<org.apache.iceberg.data.Record>buildPositionWriter();
        try (writer) {
            writer.write(PositionDelete.<org.apache.iceberg.data.Record>create().set(row.path(), row.position()));
        }
        return writer.toDeleteFile();
    }

    private static Map<Long, Integer> icebergRows(Table table, long snapshot) throws Exception {
        var result = new HashMap<Long, Integer>();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : rows) {
                assertThat(result.put((Long) row.getField("id"), (Integer) row.getField("value"))).isNull();
            }
        }
        return Map.copyOf(result);
    }
}
