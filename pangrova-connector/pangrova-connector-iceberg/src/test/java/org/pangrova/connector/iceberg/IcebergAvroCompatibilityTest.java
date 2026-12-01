package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.apache.avro.AvroTypeException;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericFixed;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.avro.DataWriter;
import org.apache.iceberg.data.avro.PlannedDataReader;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.handle.IcebergSplit;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.types.enums.PangrovaType;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Official Iceberg 1.12.0, public Avro byte[] codec and independent standard-manifest qualification. */
class IcebergAvroCompatibilityTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "fixed_value", Types.FixedType.ofLength(3)),
            Types.NestedField.required(2, "tail", Types.IntegerType.get()));
    private static final byte[] EXPECTED = {-128, 0, 1};
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "test"; }
        @Override public Optional<String> getCatalog() { return Optional.of("avro"); }
        @Override public Optional<String> getSchema() { return Optional.of("data"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "fixture"); }
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
    };
    @TempDir Path warehouse;

    @Test
    void officialStandardPublicCodecKeepsFixedBytesAndFollowingFieldsInAnActualUnpartitionedTable() throws Exception {
        try (var catalog = catalog()) {
            var table = create(catalog, "ordinary", PartitionSpec.unpartitioned());
            var file = writeAvro(table, buffers());
            try (var rows = independent(file.location())) {
                int count = 0;
                while (rows.hasNext()) {
                    var row = rows.next();
                    assertThat(((GenericFixed) row.get("fixed_value")).bytes()).containsExactly(EXPECTED);
                    assertThat(row.get("tail")).isEqualTo(1234);
                    count++;
                }
                assertThat(count).isEqualTo(4);
            }
            verifyPublicReader(table, file, SCHEMA, true);
            verifyPublicReader(table, file, SCHEMA.select("tail"), false);
            table.newAppend().appendFile(file).commit();
            try (var rows = IcebergGenerics.read(table).build()) {
                assertThat(rows).hasSize(4).allSatisfy(IcebergAvroCompatibilityTest::assertRow);
            }
            IcebergManifestCompatibility.requireWrite(table, table.currentSnapshot().snapshotId());
            // Ordinary Avro remains distinct from Pangrova's qualified Native metadata Avro path.
            var split = IcebergSplit.builder(file.location(), 0, file.fileSizeInBytes(), "AVRO")
                    .tableName("avro.data.ordinary").snapshotId(table.currentSnapshot().snapshotId()).build();
            assertThatThrownBy(split::toDataSplit).hasMessageContaining("ordinary Avro data files");
            var provider = new IcebergPageSourceProvider(catalog);
            assertThatThrownBy(() -> provider.createPageSource(ConnectorTransactionHandle.empty(), SESSION,
                    split, IcebergTableHandleFactory.fromTable("data", "ordinary", table), List.of(), DynamicFilter.ALL))
                    .isInstanceOf(ConnectorException.class).hasMessageContaining("ordinary Avro data files");
        }
    }

    @Test
    void actualInternalFixedPartitionManifestCannotEnterSelectedReadWriteOrCleanup() throws Exception {
        try (var catalog = catalog()) {
            var table = create(catalog, "fixed_partition", PartitionSpec.builderFor(SCHEMA).identity("fixed_value").build());
            var file = writeAvro(table, List.of(ByteBuffer.wrap(EXPECTED.clone())));
            // Deliberately exercise the unmodified official SDK on an isolated test table. It acknowledges
            // its own mutually incompatible InternalWriter/InternalReader encoding, not standard Avro.
            table.newAppend().appendFile(file).commit();
            var snapshot = table.currentSnapshot();
            String manifest = snapshot.allManifests(table.io()).get(0).path();
            try (var independent = independent(manifest)) {
                assertThatThrownBy(independent::next).isInstanceOf(AvroTypeException.class);
            }
            unsupported(() -> IcebergManifestCompatibility.requireSelected(table, snapshot));
            unsupported(() -> IcebergManifestCompatibility.requireWrite(table, snapshot.snapshotId()));
            var metadata = new IcebergMetadata(catalog, "avro");
            var handle = metadata.getPhysicalTableHandle(SESSION, new SchemaTableName("data", "fixed_partition"));
            unsupported(() -> metadata.bindRead(SESSION, handle));
            unsupported(() -> metadata.beginInsert(SESSION, handle));
            var procedures = new IcebergMaintenanceProcedures(catalog);
            unsupported(() -> procedures.execute("expire_snapshots", Map.of("arg0", "data.fixed_partition",
                    "arg1", "1", "arg2", String.valueOf(System.currentTimeMillis() + 60_000))));
            assertThat(catalog.loadTable(TableIdentifier.of("data", "fixed_partition")).currentSnapshot().snapshotId())
                    .isEqualTo(snapshot.snapshotId());
            var splits = new IcebergSplitManager("avro", catalog, new IcebergExpressionToSubstrait());
            unsupported(() -> splits.getSplits(ConnectorTransactionHandle.empty(), SESSION, handle,
                    DynamicFilter.ALL, Constraint.EMPTY));
            try (var io = new RecordingPrefixIO(configuration())) {
                unsupported(() -> IcebergOrphanFileRemover.sweep(table, io, Long.MAX_VALUE, table.name(), true));
                assertThat(io.listCalls).isZero();
                assertThat(io.deleteCalls).isZero();
                assertThat(Files.isRegularFile(path(file.location()))).isTrue();
            }
        }
    }

    @Test
    void fixedDataColumnAndBucketResultRemainQualifiedAndUnusedHistoricalSpecDoesNotRejectARead() throws Exception {
        try (var catalog = catalog()) {
            var table = create(catalog, "history", PartitionSpec.unpartitioned());
            var first = writeParquet(table);
            table.newAppend().appendFile(first).commit();
            long selected = table.currentSnapshot().snapshotId();
            // External metadata evolution may retain an affected spec that never wrote a manifest.
            table.updateSpec().addField("fixed_value").commit();
            assertThat(table.spec().partitionType().fields().get(0).type().typeId()).isEqualTo(Types.FixedType.ofLength(3).typeId());
            unsupported(() -> IcebergManifestCompatibility.requireWrite(table, selected));
            IcebergManifestCompatibility.requireSelected(table, table.snapshot(selected));
            table.updateSpec().removeField("fixed_value").addField(org.apache.iceberg.expressions.Expressions.bucket("fixed_value", 4)).commit();
            IcebergManifestCompatibility.requireWrite(table, selected);
            var second = writeParquet(table);
            table.newAppend().appendFile(second).commit();
            IcebergManifestCompatibility.requireSelected(table, table.currentSnapshot());
            IcebergManifestCompatibility.requireAllRetained(table);
            assertThat(table.spec().partitionType().fields().get(0).type().typeId()).isEqualTo(Types.IntegerType.get().typeId());
            try (var rows = IcebergGenerics.read(table).build()) {
                assertThat(rows).hasSize(2).allSatisfy(IcebergAvroCompatibilityTest::assertRow);
            }
            var metadata = new IcebergMetadata(catalog, "avro");
            var handle = (IcebergTableHandle) metadata.getPhysicalTableHandle(SESSION, new SchemaTableName("data", "history"));
            assertThat(metadata.bindRead(SESSION, handle.withTimeTravelSnapshot(Long.toString(selected))).snapshotId()).hasValue(selected);
            assertThat(metadata.beginInsert(SESSION, handle)).isNotNull();
        }
    }

    @Test
    void createAndPendingPartitionAlterRejectPhysicalFixedWithoutChangingCatalog() throws Exception {
        try (var catalog = catalog()) {
            var metadata = new IcebergMetadata(catalog, "avro");
            var missing = new SchemaTableName("data", "failed_create");
            var declaration = new ConnectorTableMetadata(missing, List.of("fixed_value"),
                    List.of(new ConnectorTableMetadata.Column("fixed_value", PangrovaType.FIXED)),
                    Map.of("partition-by", "fixed_value"));
            unsupported(() -> metadata.createTable(SESSION, declaration));
            assertThat(catalog.tableExists(TableIdentifier.of("data", "failed_create"))).isFalse();
            var table = create(catalog, "alter", PartitionSpec.unpartitioned());
            var handle = IcebergTableHandleFactory.fromTable("data", "alter", table);
            int original = table.spec().specId();
            unsupported(() -> IcebergDdlOperations.setPartitionSpec(catalog, handle,
                    List.of(Map.entry("", List.of("fixed_value")))));
            table.refresh();
            assertThat(table.spec().specId()).isEqualTo(original);
            assertThat(table.spec().isUnpartitioned()).isTrue();
            // An actual non-FIXED result from the same source is still accepted.
            IcebergDdlOperations.setPartitionSpec(catalog, handle, List.of(Map.entry("bucket", List.of("fixed_value", "4"))));
            table.refresh();
            assertThat(table.spec().partitionType().fields().get(0).type()).isEqualTo(Types.IntegerType.get());
        }
    }

    @Test
    void unreadableOrdinaryManifestStopsAllOrphanEnumerationAndDeletion() throws Exception {
        try (var catalog = catalog(); var io = new RecordingPrefixIO(configuration())) {
            var table = create(catalog, "incomplete", PartitionSpec.unpartitioned());
            var file = writeParquet(table);
            table.newAppend().appendFile(file).commit();
            // Corrupt only the isolated fixture's manifest, preserving its actual data object.
            Path manifest = path(table.currentSnapshot().allManifests(table.io()).get(0).path());
            Files.write(manifest, new byte[] {1});
            assertThatThrownBy(() -> IcebergOrphanFileRemover.sweep(table, io, Long.MAX_VALUE, table.name(), false))
                    .isInstanceOf(RuntimeException.class);
            assertThat(io.listCalls).isZero();
            assertThat(io.deleteCalls).isZero();
            assertThat(Files.isRegularFile(path(file.location()))).isTrue();
        }
    }

    private static void unsupported(Runnable operation) {
        assertThatThrownBy(operation::run).isInstanceOfSatisfying(ConnectorException.class,
                failure -> assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION))
                .hasMessageContaining("FIXED partition manifest");
    }

    private HadoopCatalog catalog() {
        var catalog = new HadoopCatalog(configuration(), warehouse.toString());
        catalog.createNamespace(Namespace.of("data"));
        return catalog;
    }

    private static Configuration configuration() {
        var config = new Configuration();
        config.set("fs.file.impl", RawLocalFileSystem.class.getName());
        config.setBoolean("fs.file.impl.disable.cache", true);
        return config;
    }

    private static Table create(HadoopCatalog catalog, String name, PartitionSpec spec) {
        return catalog.createTable(TableIdentifier.of("data", name), SCHEMA, spec, Map.of("format-version", "2"));
    }

    private static List<ByteBuffer> buffers() {
        var heap = ByteBuffer.wrap(new byte[] {9, -128, 0, 1, 9});
        heap.position(1).limit(4);
        var direct = ByteBuffer.allocateDirect(5);
        direct.put(new byte[] {9, -128, 0, 1, 9}).position(1).limit(4);
        return List.of(heap, heap.asReadOnlyBuffer(), heap.slice(), direct);
    }

    private static Record row(byte[] bytes) {
        var row = GenericRecord.create(SCHEMA);
        row.setField("fixed_value", bytes);
        row.setField("tail", 1234);
        return row;
    }

    private static DataFile writeAvro(Table table, List<ByteBuffer> inputs) throws IOException {
        var builder = Avro.writeData(table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".avro"))
                .schema(SCHEMA).withSpec(table.spec()).createWriterFunc(DataWriter::create);
        if (table.spec().isPartitioned()) builder.withPartition(partition(table));
        org.apache.iceberg.io.DataWriter<Record> writer = builder.build();
        try (writer) {
            for (var input : inputs) {
                int position = input.position();
                int limit = input.limit();
                byte[] bytes = new byte[input.remaining()];
                input.duplicate().get(bytes);
                writer.write(row(bytes));
                assertThat(input.position()).isEqualTo(position);
                assertThat(input.limit()).isEqualTo(limit);
            }
        }
        assertThat(writer.toDataFile().format()).isEqualTo(FileFormat.AVRO);
        return writer.toDataFile();
    }

    private static DataFile writeParquet(Table table) throws IOException {
        var builder = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .schema(SCHEMA).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create);
        if (table.spec().isPartitioned()) builder.withPartition(partition(table));
        org.apache.iceberg.io.DataWriter<Record> writer = builder.build();
        try (writer) {
            writer.write(row(EXPECTED.clone()));
        }
        return writer.toDataFile();
    }

    private static PartitionKey partition(Table table) {
        var key = new PartitionKey(table.spec(), SCHEMA);
        key.partition(new InternalRecordWrapper(SCHEMA.asStruct()).wrap(row(EXPECTED.clone())));
        return key;
    }

    private static void verifyPublicReader(Table table, DataFile file, Schema projection, boolean includeFixed)
            throws IOException {
        try (var rows = Avro.read(table.io().newInputFile(file.location())).project(projection)
                .createResolvingReader(PlannedDataReader::create).<Record>build()) {
            var actual = new ArrayList<Integer>();
            for (var row : rows) {
                if (includeFixed) assertRow(row);
                actual.add((Integer) row.getField("tail"));
            }
            assertThat(actual).containsExactly(1234, 1234, 1234, 1234);
        }
    }

    private static void assertRow(Record row) {
        assertThat((byte[]) row.getField("fixed_value")).containsExactly(EXPECTED);
        assertThat(row.getField("tail")).isEqualTo(1234);
    }

    private static DataFileReader<org.apache.avro.generic.GenericRecord> independent(String location) throws IOException {
        return new DataFileReader<>(path(location).toFile(), new GenericDatumReader<>());
    }

    private static Path path(String location) {
        return location.contains("://") ? Path.of(URI.create(location)) : Path.of(location);
    }

    private static final class RecordingPrefixIO implements SupportsPrefixOperations, AutoCloseable {
        private final HadoopFileIO delegate;
        private int listCalls;
        private int deleteCalls;

        private RecordingPrefixIO(Configuration configuration) { delegate = new HadoopFileIO(configuration); }
        @Override public Iterable<FileInfo> listPrefix(String prefix) {
            listCalls++;
            return delegate.listPrefix(prefix);
        }
        @Override public void deletePrefix(String prefix) {
            deleteCalls++;
            delegate.deletePrefix(prefix);
        }
        @Override public InputFile newInputFile(String path) { return delegate.newInputFile(path); }
        @Override public OutputFile newOutputFile(String path) { return delegate.newOutputFile(path); }
        @Override public void deleteFile(String path) {
            deleteCalls++;
            delegate.deleteFile(path);
        }
        @Override public Map<String, String> properties() { return Map.of(); }
        @Override public void close() { delegate.close(); }
    }
}
