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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.CATALOG;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.currentPaimonTable;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.openCatalog;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.verifyRangeMode;

/** Official higher-precision time-of-day source declarations through the existing durable CDC write chain. */
class CdcTemporalPublicationIntegrationTest {

    private static final LocalTime ICEBERG_TIME = LocalTime.of(12, 34, 56, 789_123_000);
    private static final LocalTime PAIMON_TIME = LocalTime.of(12, 34, 56, 789_000_000);
    private static final long BIGINT = 1_529_507_596_945_104L;

    @Test
    void officialTimeDeclarationsReachPaimonWithExactMillisecondValues(@TempDir Path warehouse) throws Exception {
        verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty());
    }

    @Test
    void officialTimeDeclarationsReachIcebergWithExactMicrosecondValues(@TempDir Path warehouse) throws Exception {
        verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty());
    }

    static void verifyPaimon(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap) throws Exception {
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
            // Paimon stores TIME as milliseconds. MicroTime and NanoTime source declarations
            // can both be stored exactly when the original values align to milliseconds.
            var schema = org.apache.paimon.schema.Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("time_micros", DataTypes.TIME(3)).column("time_nanos", DataTypes.TIME(3))
                    .column("untyped", DataTypes.BIGINT()).column("nested", DataTypes.ARRAY(DataTypes.TIME(3)))
                    .option("bucket", "1").option("bucket-key", "id").option("file.format", "parquet").build();
            catalog.createTable(id, schema, false);
            var initial = currentPaimonTable(catalog, id);
            var builder = initial.newBatchWriteBuilder();
            try (var io = new org.apache.paimon.disk.IOManagerImpl(warehouse.resolve("initial-spill").toString());
                    var write = builder.newWrite(); var commit = builder.newCommit()) {
                write.withIOManager(io);
                write.write(org.apache.paimon.data.GenericRow.of(1L, null, null, 0L, null));
                commit.commit(write.prepareCommit());
            }
            long original = currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id();
            var batch = batch("paimon");
            var publication = verifyRangeMode(db,
                    new PaimonMetadata(catalog, CATALOG, new PaimonSplitRegistry()),
                    new PaimonMetadata(peer, CATALOG, new PaimonSplitRegistry()),
                    new PaimonPageSinkProvider(peer, warehouse.resolve("time-spill").toString()),
                    new PaimonOutputHandleCodec(), "INSERT", batch,
                    () -> currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id(),
                    OptionalInt.empty(), broker(bootstrap, batch)).orElseThrow();
            try (var observer = org.apache.paimon.catalog.CatalogFactory.createCatalog(context)) {
                var table = currentPaimonTable(observer, id);
                assertPaimonRows(table, original, Set.of(1L));
                assertPaimonRows(table, publication.snapshot(), Set.of(1L, 2L, 3L));
            }
        }
    }

    private static void assertPaimonRows(org.apache.paimon.table.FileStoreTable table, long snapshot,
            Set<Long> expectedIds) throws Exception {
        var read = table.copy(Map.of("scan.snapshot-id", Long.toString(snapshot))).newReadBuilder();
        Set<Long> ids = new HashSet<>();
        int millis = Math.toIntExact(PAIMON_TIME.toNanoOfDay() / 1_000_000L);
        try (var rows = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                long id = row.getLong(0);
                assertThat(ids.add(id)).isTrue();
                if (id == 2L) {
                    assertThat(row.getInt(1)).isEqualTo(millis);
                    assertThat(row.getInt(2)).isEqualTo(millis);
                    assertThat(row.getLong(3)).isEqualTo(BIGINT);
                    assertThat(row.getArray(4).size()).isEqualTo(2);
                    assertThat(row.getArray(4).getInt(0)).isEqualTo(millis);
                    assertThat(row.getArray(4).isNullAt(1)).isTrue();
                } else {
                    assertThat(row.isNullAt(1)).isTrue();
                    assertThat(row.isNullAt(2)).isTrue();
                    assertThat(row.getLong(3)).isEqualTo(id == 1L ? 0L : 42L);
                    assertThat(row.isNullAt(4)).isTrue();
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrderElementsOf(expectedIds);
    }

    static void verifyIceberg(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap) throws Exception {
        String name = "cdc-time-" + UUID.randomUUID();
        try (var catalog = openCatalog(db, warehouse, name); var peer = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "time_micros", Types.TimeType.get()),
                    Types.NestedField.optional(3, "time_nanos", Types.TimeType.get()),
                    Types.NestedField.optional(4, "untyped", Types.LongType.get()),
                    Types.NestedField.optional(5, "nested", Types.ListType.ofOptional(6, Types.TimeType.get())));
            var id = TableIdentifier.of("raw", "events");
            var table = catalog.createTable(id, schema, PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var output = table.io().newOutputFile(table.location() + "/data/initial-" + UUID.randomUUID() + ".parquet");
            var writer = Parquet.writeData(output).schema(schema).createWriterFunc(GenericParquetWriter::create)
                    .withSpec(table.spec()).build();
            try (writer) {
                var row = GenericRecord.create(schema);
                row.setField("id", 1L);
                row.setField("untyped", 0L);
                writer.write(row);
            }
            table.newAppend().appendFile(writer.toDataFile()).commit();
            long original = catalog.loadTable(id).currentSnapshot().snapshotId();
            var batch = batch("iceberg");
            var publication = verifyRangeMode(db, new IcebergMetadata(catalog, CATALOG),
                    new IcebergMetadata(peer, CATALOG), new IcebergPageSinkProvider(peer),
                    new IcebergOutputHandleCodec(), "INSERT", batch,
                    () -> catalog.loadTable(id).currentSnapshot().snapshotId(), OptionalInt.empty(),
                    broker(bootstrap, batch)).orElseThrow();
            try (var observer = openCatalog(db, warehouse, name)) {
                var independent = observer.loadTable(id);
                assertIcebergRows(independent, original, Set.of(1L));
                assertIcebergRows(independent, publication.snapshot(), Set.of(1L, 2L, 3L));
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
                if (id == 2L) {
                    assertThat(row.getField("time_micros")).isEqualTo(ICEBERG_TIME);
                    assertThat(row.getField("time_nanos")).isEqualTo(ICEBERG_TIME);
                    assertThat(row.getField("untyped")).isEqualTo(BIGINT);
                    assertThat(row.getField("nested")).isEqualTo(Arrays.asList(ICEBERG_TIME, null));
                } else {
                    assertThat(row.getField("time_micros")).isNull();
                    assertThat(row.getField("time_nanos")).isNull();
                    assertThat(row.getField("untyped")).isEqualTo(id == 1L ? 0L : 42L);
                    assertThat(row.getField("nested")).isNull();
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrderElementsOf(expectedIds);
    }

    private static Optional<KafkaPublicationSource> broker(Optional<String> bootstrap,
            CdcCheckpointPublicationIntegrationTest.RangeFixture batch) throws Exception {
        return bootstrap.isPresent() ? Optional.of(KafkaPublicationSource.produce(
                bootstrap.orElseThrow(), batch.payloads())) : Optional.empty();
    }

    // Produced by DebeziumConnectTimeOfDayTest.publicationMessage(...) via Kafka Connect 3.7.0 JsonConverter.
    private static CdcCheckpointPublicationIntegrationTest.RangeFixture batch(String format) throws IOException {
        var time = Optional.of(Instant.ofEpochMilli(1700000000000L));
        return new CdcCheckpointPublicationIntegrationTest.RangeFixture(List.of(
                resource("/cdc/debezium-time-" + format + "-2.json"), resource("/cdc/debezium-time-null-3.json")),
                List.of(), 2, time, time, Integer.MAX_VALUE, "debezium-json");
    }

    private static String resource(String path) throws IOException {
        try (var fixture = Objects.requireNonNull(CdcTemporalPublicationIntegrationTest.class
                .getResourceAsStream(path), "official Kafka Connect fixture")) {
            return new String(fixture.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
