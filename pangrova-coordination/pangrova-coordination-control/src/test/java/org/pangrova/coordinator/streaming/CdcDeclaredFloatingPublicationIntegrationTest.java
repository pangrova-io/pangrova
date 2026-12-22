package org.pangrova.coordinator.streaming;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.write.IcebergPageSinkProvider;
import org.pangrova.connector.paimon.PaimonMetadata;
import org.pangrova.connector.paimon.PaimonSplitRegistry;
import org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec;
import org.pangrova.connector.paimon.write.PaimonPageSinkProvider;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.function.LongSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.CATALOG;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.currentPaimonTable;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.openCatalog;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.verifyRangeMode;

/** Verifies actual declared floating values at independently reopened SDK snapshots and durable checkpoints. */
class CdcDeclaredFloatingPublicationIntegrationTest {
    private static final BigDecimal EXACT_DECIMAL = new BigDecimal("2.345600");
    private static final BigDecimal WIDE = new BigDecimal("4611686018427387904.00");

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialDeclaredFloatingValuesReachPaimonWithoutImplicitDecimalRounding(boolean reject, @TempDir Path warehouse)
            throws Exception {
        verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty(), reject);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialDeclaredFloatingValuesReachIcebergWithoutImplicitDecimalRounding(boolean reject, @TempDir Path warehouse)
            throws Exception {
        verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty(), reject);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialCanalFloatingValuesReachPaimonWithoutImplicitDecimalRounding(boolean reject, @TempDir Path warehouse)
            throws Exception {
        verifyCanalPaimon((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty(), reject);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialCanalFloatingValuesReachIcebergWithoutImplicitDecimalRounding(boolean reject, @TempDir Path warehouse)
            throws Exception {
        verifyCanalIceberg((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty(), reject);
    }

    static void verifyCanalPaimon(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap, boolean reject)
            throws Exception {
        verifyPaimon(db, warehouse, bootstrap, reject, true);
    }

    static void verifyCanalIceberg(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap, boolean reject)
            throws Exception {
        verifyIceberg(db, warehouse, bootstrap, reject, true);
    }

    static void verifyPaimon(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap, boolean reject)
            throws Exception {
        verifyPaimon(db, warehouse, bootstrap, reject, false);
    }

    private static void verifyPaimon(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap,
            boolean reject, boolean canal) throws Exception {
        var options = new org.apache.paimon.options.Options();
        options.setString("warehouse", warehouse.toUri().toString());
        options.setString("metastore", "jdbc");
        options.setString("uri", db.getURL());
        options.setString("jdbc.user", db.getUser());
        options.setString("jdbc.password", db.getPassword() == null ? "" : db.getPassword());
        var context = org.apache.paimon.catalog.CatalogContext.create(options);
        try (var catalog = org.apache.paimon.catalog.CatalogFactory.createCatalog(context);
                var peer = org.apache.paimon.catalog.CatalogFactory.createCatalog(context)) {
            catalog.createDatabase("raw", false);
            var id = org.apache.paimon.catalog.Identifier.create("raw", "events");
            var schema = org.apache.paimon.schema.Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("floating_long", DataTypes.BIGINT()).column("floating_decimal", DataTypes.DECIMAL(30, 2))
                    .column("fraction", DataTypes.DECIMAL(10, 2)).column("float_widen", DataTypes.DOUBLE())
                    .column("exact_decimal", DataTypes.DECIMAL(10, 6)).column("signed_zero", DataTypes.DOUBLE())
                    .column("nested", DataTypes.ARRAY(DataTypes.DOUBLE()))
                    .option("bucket", "1").option("bucket-key", "id").option("file.format", "parquet").build();
            catalog.createTable(id, schema, false);
            var initial = currentPaimonTable(catalog, id);
            var builder = initial.newBatchWriteBuilder();
            try (var io = new org.apache.paimon.disk.IOManagerImpl(warehouse.resolve("initial-spill").toString());
                    var write = builder.newWrite(); var commit = builder.newCommit()) {
                write.withIOManager(io);
                write.write(org.apache.paimon.data.GenericRow.of(1L, null, null, null, null, null, null, null));
                commit.commit(write.prepareCommit());
            }
            long original = currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id();
            var batch = batch(reject, canal);
            long published = verifyPublication(db, new PaimonMetadata(catalog, CATALOG, new PaimonSplitRegistry()),
                    new PaimonMetadata(peer, CATALOG, new PaimonSplitRegistry()),
                    new PaimonPageSinkProvider(peer, warehouse.resolve("spill").toString()),
                    new PaimonOutputHandleCodec(), batch,
                    () -> currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id(),
                    broker(bootstrap, batch), reject);
            try (var observer = org.apache.paimon.catalog.CatalogFactory.createCatalog(context)) {
                var table = currentPaimonTable(observer, id);
                assertPaimonRows(table, original, Set.of(1L), canal);
                assertPaimonRows(table, published, reject ? Set.of(1L) : Set.of(1L, 2L, 3L), canal);
            }
        }
    }

    private static void assertPaimonRows(org.apache.paimon.table.FileStoreTable table, long snapshot,
            Set<Long> expectedIds, boolean canal) throws Exception {
        var read = table.copy(java.util.Map.of("scan.snapshot-id", Long.toString(snapshot))).newReadBuilder();
        Set<Long> ids = new HashSet<>();
        try (var rows = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                long id = row.getLong(0);
                assertThat(ids.add(id)).isTrue();
                if (id == 1L) {
                    for (int i = 1; i <= 7; i++) {
                        assertThat(row.isNullAt(i)).isTrue();
                    }
                } else {
                    assertValues(id, row.getLong(1), row.getDecimal(2, 30, 2).toBigDecimal(),
                            row.getDecimal(3, 10, 2).toBigDecimal(), row.getDouble(4),
                            row.getDecimal(5, 10, 6).toBigDecimal(), row.getDouble(6));
                    assertPaimonNested(row, canal);
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrderElementsOf(expectedIds);
    }

    private static void assertPaimonNested(org.apache.paimon.data.InternalRow row, boolean canal) {
        if (canal) {
            assertThat(row.isNullAt(7)).isTrue();
        } else {
            var nested = row.getArray(7);
            assertThat(nested.size()).isEqualTo(3);
            assertThat(nested.getDouble(0)).isEqualTo((double) 0.1f);
            assertThat(Double.doubleToRawLongBits(nested.getDouble(1))).isEqualTo(Long.MIN_VALUE);
            assertThat(nested.isNullAt(2)).isTrue();
        }
    }

    static void verifyIceberg(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap, boolean reject)
            throws Exception {
        verifyIceberg(db, warehouse, bootstrap, reject, false);
    }

    private static void verifyIceberg(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap,
            boolean reject, boolean canal) throws Exception {
        String name = "cdc-declared-floating-" + UUID.randomUUID();
        try (var catalog = openCatalog(db, warehouse, name); var peer = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "floating_long", Types.LongType.get()),
                    Types.NestedField.optional(3, "floating_decimal", Types.DecimalType.of(30, 2)),
                    Types.NestedField.optional(4, "fraction", Types.DecimalType.of(10, 2)),
                    Types.NestedField.optional(5, "float_widen", Types.DoubleType.get()),
                    Types.NestedField.optional(6, "exact_decimal", Types.DecimalType.of(10, 6)),
                    Types.NestedField.optional(7, "signed_zero", Types.DoubleType.get()),
                    Types.NestedField.optional(8, "nested", Types.ListType.ofOptional(9, Types.DoubleType.get())));
            var id = TableIdentifier.of("raw", "events");
            var table = catalog.createTable(id, schema, PartitionSpec.unpartitioned(), java.util.Map.of("format-version", "2"));
            seedIceberg(table);
            long original = catalog.loadTable(id).currentSnapshot().snapshotId();
            var batch = batch(reject, canal);
            long published = verifyPublication(db, new IcebergMetadata(catalog, CATALOG),
                    new IcebergMetadata(peer, CATALOG), new IcebergPageSinkProvider(peer),
                    new IcebergOutputHandleCodec(), batch, () -> catalog.loadTable(id).currentSnapshot().snapshotId(),
                    broker(bootstrap, batch), reject);
            try (var observer = openCatalog(db, warehouse, name)) {
                var independent = observer.loadTable(id);
                assertIcebergRows(independent, original, Set.of(1L), canal);
                assertIcebergRows(independent, published, reject ? Set.of(1L) : Set.of(1L, 2L, 3L), canal);
            }
        }
    }

    private static void seedIceberg(Table table) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/initial-" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", 1L);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static void assertIcebergRows(Table table, long snapshot, Set<Long> expectedIds, boolean canal)
            throws IOException {
        Set<Long> ids = new HashSet<>();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : rows) {
                long id = (Long) row.getField("id");
                assertThat(ids.add(id)).isTrue();
                if (id == 1L) {
                    for (int i = 1; i <= 7; i++) {
                        assertThat(row.get(i)).isNull();
                    }
                } else {
                    assertValues(id, (Long) row.getField("floating_long"),
                            (BigDecimal) row.getField("floating_decimal"), (BigDecimal) row.getField("fraction"),
                            (Double) row.getField("float_widen"), (BigDecimal) row.getField("exact_decimal"),
                            (Double) row.getField("signed_zero"));
                    assertIcebergNested(row.getField("nested"), canal);
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrderElementsOf(expectedIds);
    }

    private static void assertIcebergNested(Object value, boolean canal) {
        if (canal) {
            assertThat(value).isNull();
        } else {
            var nested = (List<?>) value;
            assertThat(nested).hasSize(3);
            assertThat(nested.get(0)).isEqualTo((double) 0.1f);
            assertThat(Double.doubleToRawLongBits((Double) nested.get(1))).isEqualTo(Long.MIN_VALUE);
            assertThat(nested.get(2)).isNull();
        }
    }

    private static void assertValues(long id, long integral, BigDecimal wide, BigDecimal fraction,
            double widened, BigDecimal exact, double signedZero) {
        assertThat(id).isIn(2L, 3L);
        assertThat(integral).isEqualTo(id == 2L ? 1L << 62 : Long.MIN_VALUE);
        assertThat(wide).isEqualTo(WIDE);
        assertThat(fraction).isEqualTo(new BigDecimal(id == 2L ? "0.50" : "12.50"));
        assertThat(widened).isEqualTo((double) 0.1f);
        assertThat(exact).isEqualTo(EXACT_DECIMAL);
        assertThat(Double.doubleToRawLongBits(signedZero)).isEqualTo(Long.MIN_VALUE);
    }

    private static long verifyPublication(PGSimpleDataSource db, ConnectorMetadata metadata,
            ConnectorMetadata reopened, ConnectorPageSinkProvider sinks, ConnectorOutputHandleCodec codec,
            CdcCheckpointPublicationIntegrationTest.RangeFixture batch, LongSupplier snapshot,
            Optional<KafkaPublicationSource> source, boolean reject) throws Exception {
        if (!reject) {
            return verifyRangeMode(db, metadata, reopened, sinks, codec, "INSERT", batch, snapshot,
                    OptionalInt.empty(), source).orElseThrow().snapshot();
        }
        long original = snapshot.getAsLong();
        assertThatThrownBy(() -> verifyRangeMode(db, metadata, reopened, sinks, codec, "INSERT", batch, snapshot,
                OptionalInt.empty(), source)).hasMessageContaining("fraction").hasMessageContaining("DECIMAL");
        assertThat(snapshot.getAsLong()).isEqualTo(original);
        try (var connection = db.getConnection(); var statement = connection.createStatement()) {
            try (var receipts = statement.executeQuery("SELECT count(*) FROM write_commit_receipts WHERE cdc_write")) {
                assertThat(receipts.next()).isTrue();
                assertThat(receipts.getLong(1)).isZero();
            }
            try (var offsets = statement.executeQuery("SELECT committed_offset FROM ingestion_stream_offsets")) {
                int count = 0;
                while (offsets.next()) {
                    assertThat(offsets.getLong(1)).isEqualTo(source.isPresent() ? 0L : 5L);
                    count++;
                }
                assertThat(count).isEqualTo(source.isPresent() ? 2 : 1);
            }
        }
        return original;
    }

    private static Optional<KafkaPublicationSource> broker(Optional<String> bootstrap,
            CdcCheckpointPublicationIntegrationTest.RangeFixture batch) throws Exception {
        return bootstrap.isPresent() ? Optional.of(KafkaPublicationSource.produce(
                bootstrap.orElseThrow(), batch.payloads())) : Optional.empty();
    }

    private static CdcCheckpointPublicationIntegrationTest.RangeFixture batch(boolean reject, boolean canal) throws IOException {
        var time = Optional.of(Instant.ofEpochMilli(1700000000000L));
        return new CdcCheckpointPublicationIntegrationTest.RangeFixture(List.of(
                resource(2, reject, canal), resource(3, reject, canal)), List.of(), 2, time, time,
                Integer.MAX_VALUE, canal ? "canal-json" : "debezium-json");
    }

    // The fixtures are generated by DebeziumConnectFloatingTest with the official Connect3.7 producer.
    private static String resource(long id, boolean reject, boolean canal) throws IOException {
        String prefix = canal ? "/cdc/canal-declared-floating-" : "/cdc/debezium-declared-floating-";
        String path = prefix + id + "-" + reject + ".json";
        try (var input = Objects.requireNonNull(CdcDeclaredFloatingPublicationIntegrationTest.class
                .getResourceAsStream(path))) {
            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
