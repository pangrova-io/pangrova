package org.pangrova.coordinator.streaming;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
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

/** Official INT64 producer values reaching precise DECIMAL destinations through actual SDK publication. */
class CdcIntegralDecimalPublicationIntegrationTest {

    private static final BigDecimal MAXIMUM = new BigDecimal("9223372036854775807.00");

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialIntegralDecimalReachesActualPaimonPublication(boolean reject, @TempDir Path warehouse)
            throws Exception {
        verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty(), reject);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialIntegralDecimalReachesActualIcebergPublication(boolean reject, @TempDir Path warehouse)
            throws Exception {
        verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty(), reject);
    }

    static void verifyPaimon(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap,
            boolean reject) throws Exception {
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
                    .column("weights", DataTypes.MAP(DataTypes.INT(), DataTypes.DECIMAL(24, 2)))
                    .column("amount", DataTypes.DECIMAL(reject ? 3 : 24, 2))
                    .column("declared_decimal", DataTypes.DECIMAL(10, 6))
                    .option("bucket", "1").option("bucket-key", "id").option("file.format", "parquet").build();
            catalog.createTable(id, schema, false);
            var initial = currentPaimonTable(catalog, id);
            var builder = initial.newBatchWriteBuilder();
            try (var io = new org.apache.paimon.disk.IOManagerImpl(warehouse.resolve("initial-spill").toString());
                    var write = builder.newWrite(); var commit = builder.newCommit()) {
                write.withIOManager(io);
                write.write(org.apache.paimon.data.GenericRow.of(1L, null, null, null));
                commit.commit(write.prepareCommit());
            }
            long original = currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id();
            var metadata = new PaimonMetadata(catalog, CATALOG, new PaimonSplitRegistry());
            var reopened = new PaimonMetadata(peer, CATALOG, new PaimonSplitRegistry());
            var sinks = new PaimonPageSinkProvider(peer, warehouse.resolve("map-spill").toString());
            var batch = batch();
            long published = verifyPublication(db, metadata, reopened, sinks, new PaimonOutputHandleCodec(),
                    batch, () -> currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id(),
                    broker(bootstrap, batch), reject, "precision");
            try (var observer = org.apache.paimon.catalog.CatalogFactory.createCatalog(context)) {
                var table = currentPaimonTable(observer, id);
                assertPaimonRows(table, original, Set.of(1L));
                assertPaimonRows(table, published, reject ? Set.of(1L) : Set.of(1L, 2L, 3L));
            }
        }
    }

    private static void assertPaimonRows(org.apache.paimon.table.FileStoreTable table, long snapshot,
            Set<Long> expectedIds) throws Exception {
        var read = table.copy(Map.of("scan.snapshot-id", Long.toString(snapshot))).newReadBuilder();
        Set<Long> ids = new HashSet<>();
        try (var rows = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                long id = row.getLong(0);
                assertThat(ids.add(id)).isTrue();
                if (id == 1L) {
                    assertThat(row.isNullAt(1)).isTrue();
                    assertThat(row.isNullAt(2)).isTrue();
                    assertThat(row.isNullAt(3)).isTrue();
                } else {
                    assertThat(id).isIn(2L, 3L);
                    assertThat(row.getDecimal(2, 24, 2).toBigDecimal()).isEqualTo(expectedAmount(id));
                    assertThat(row.getDecimal(3, 10, 6).toBigDecimal()).isEqualTo(new BigDecimal("1.230000"));
                    var weights = row.getMap(1);
                    Map<Integer, BigDecimal> values = new HashMap<>();
                    for (int entry = 0; entry < weights.size(); entry++) {
                        values.put(weights.keyArray().getInt(entry), weights.valueArray().isNullAt(entry) ? null
                                : weights.valueArray().getDecimal(entry, 24, 2).toBigDecimal());
                    }
                    assertWeights(values);
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrderElementsOf(expectedIds);
    }

    static void verifyIceberg(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap,
            boolean reject) throws Exception {
        String name = "cdc-integral-decimal-" + UUID.randomUUID();
        try (var catalog = openCatalog(db, warehouse, name); var peer = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "weights", Types.MapType.ofOptional(3, 4,
                            Types.IntegerType.get(), Types.DecimalType.of(24, 2))),
                    Types.NestedField.optional(5, "amount", Types.DecimalType.of(reject ? 3 : 24, 2)),
                    Types.NestedField.optional(6, "declared_decimal", Types.DecimalType.of(10, 6)));
            var id = TableIdentifier.of("raw", "events");
            var table = catalog.createTable(id, schema, PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var output = table.io().newOutputFile(table.location() + "/data/initial-" + UUID.randomUUID() + ".parquet");
            var writer = Parquet.writeData(output).schema(schema).createWriterFunc(GenericParquetWriter::create)
                    .withSpec(table.spec()).build();
            try (writer) {
                var row = GenericRecord.create(schema);
                row.setField("id", 1L);
                row.setField("weights", null);
                row.setField("amount", null);
                row.setField("declared_decimal", null);
                writer.write(row);
            }
            table.newAppend().appendFile(writer.toDataFile()).commit();
            long original = catalog.loadTable(id).currentSnapshot().snapshotId();
            var batch = batch();
            long published = verifyPublication(db, new IcebergMetadata(catalog, CATALOG),
                    new IcebergMetadata(peer, CATALOG), new IcebergPageSinkProvider(peer),
                    new IcebergOutputHandleCodec(), batch, () -> catalog.loadTable(id).currentSnapshot().snapshotId(),
                    broker(bootstrap, batch), reject, "too large");
            try (var observer = openCatalog(db, warehouse, name)) {
                var independent = observer.loadTable(id);
                assertIcebergRows(independent, original, Set.of(1L));
                assertIcebergRows(independent, published, reject ? Set.of(1L) : Set.of(1L, 2L, 3L));
            }
        }
    }

    private static void assertIcebergRows(org.apache.iceberg.Table table, long snapshot, Set<Long> expectedIds)
            throws Exception {
        Set<Long> ids = new HashSet<>();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : rows) {
                long id = ((Number) row.getField("id")).longValue();
                assertThat(ids.add(id)).isTrue();
                if (id == 1L) {
                    assertThat(row.getField("weights")).isNull();
                    assertThat(row.getField("amount")).isNull();
                    assertThat(row.getField("declared_decimal")).isNull();
                } else {
                    assertThat(id).isIn(2L, 3L);
                    assertThat(row.getField("amount")).isEqualTo(expectedAmount(id));
                    assertThat(row.getField("declared_decimal")).isEqualTo(new BigDecimal("1.230000"));
                    Map<Integer, BigDecimal> values = new HashMap<>();
                    ((Map<?, ?>) row.getField("weights")).forEach((key, value) ->
                            values.put((Integer) key, (BigDecimal) value));
                    assertWeights(values);
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrderElementsOf(expectedIds);
    }

    private static void assertWeights(Map<Integer, BigDecimal> values) {
        assertThat(values).containsEntry(4, MAXIMUM).containsEntry(9, null).hasSize(2);
        assertThat(values.get(4).equals(MAXIMUM)).isTrue();
    }

    private static long verifyPublication(PGSimpleDataSource db, ConnectorMetadata metadata,
            ConnectorMetadata reopened, ConnectorPageSinkProvider sinks, ConnectorOutputHandleCodec codec,
            CdcCheckpointPublicationIntegrationTest.RangeFixture batch, LongSupplier snapshot,
            Optional<KafkaPublicationSource> source, boolean reject, String expectedError) throws Exception {
        if (!reject) {
            return verifyRangeMode(db, metadata, reopened, sinks, codec, "INSERT", batch, snapshot,
                    OptionalInt.empty(), source).orElseThrow().snapshot();
        }
        long original = snapshot.getAsLong();
        assertThatThrownBy(() -> verifyRangeMode(db, metadata, reopened, sinks, codec, "INSERT", batch, snapshot,
                OptionalInt.empty(), source)).hasMessageContaining(expectedError);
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

    private static BigDecimal expectedAmount(long id) {
        return new BigDecimal(id == 2L ? "42.00" : "-9223372036854775808.00");
    }

    private static Optional<KafkaPublicationSource> broker(Optional<String> bootstrap,
            CdcCheckpointPublicationIntegrationTest.RangeFixture batch) throws Exception {
        return bootstrap.isPresent() ? Optional.of(KafkaPublicationSource.produce(
                bootstrap.orElseThrow(), batch.payloads())) : Optional.empty();
    }

    // The JSON bytes were generated by DebeziumConnectDecimalTest.integralPublicationMessage(id)
    // using the official Kafka Connect 3.7.0 JsonConverter (BASE64 decimal).
    private static CdcCheckpointPublicationIntegrationTest.RangeFixture batch() throws IOException {
        var time = Optional.of(Instant.ofEpochMilli(1700000000000L));
        return new CdcCheckpointPublicationIntegrationTest.RangeFixture(List.of(
                resource("/cdc/debezium-integral-decimal-2.json"), resource("/cdc/debezium-integral-decimal-3.json")),
                List.of(), 2, time, time, Integer.MAX_VALUE, "debezium-json");
    }

    private static String resource(String path) throws IOException {
        try (var fixture = Objects.requireNonNull(CdcIntegralDecimalPublicationIntegrationTest.class
                .getResourceAsStream(path), "official Kafka Connect fixture")) {
            return new String(fixture.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
