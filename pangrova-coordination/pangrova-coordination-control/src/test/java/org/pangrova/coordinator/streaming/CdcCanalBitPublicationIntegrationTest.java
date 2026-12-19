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
import java.math.BigDecimal;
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

/** Official Canal unsigned BIT values through the existing durable CDC write chain. */
class CdcCanalBitPublicationIntegrationTest {

    private static final BigDecimal WIDE_MASK = new BigDecimal("18446744073709551615");

    @Test
    void officialCanalBitReachesPaimonWithExactValues(@TempDir Path warehouse) throws Exception {
        verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty());
    }

    @Test
    void officialCanalBitReachesIcebergWithExactValues(@TempDir Path warehouse) throws Exception {
        verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty());
    }

    static void verifyPaimon(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap) throws Exception {
        var batch = batch();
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
                    .column("flag", DataTypes.INT()).column("mask", DataTypes.BIGINT())
                    .column("wide_mask", DataTypes.DECIMAL(20, 0)).column("note", DataTypes.STRING())
                    .option("bucket", "1").option("bucket-key", "id").option("file.format", "parquet").build();
            catalog.createTable(id, schema, false);
            var initial = currentPaimonTable(catalog, id);
            var builder = initial.newBatchWriteBuilder();
            try (var io = new org.apache.paimon.disk.IOManagerImpl(warehouse.resolve("initial-spill").toString());
                    var write = builder.newWrite(); var commit = builder.newCommit()) {
                write.withIOManager(io);
                write.write(org.apache.paimon.data.GenericRow.of(1L, null, null, null, null));
                commit.commit(write.prepareCommit());
            }
            long original = currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id();
            var publication = verifyRangeMode(db,
                    new PaimonMetadata(catalog, CATALOG, new PaimonSplitRegistry()),
                    new PaimonMetadata(peer, CATALOG, new PaimonSplitRegistry()),
                    new PaimonPageSinkProvider(peer, warehouse.resolve("spill").toString()),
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
        try (var rows = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                long id = row.getLong(0);
                assertThat(ids.add(id)).isTrue();
                if (id == 1L) {
                    assertThat(row.isNullAt(1)).isTrue();
                    assertThat(row.isNullAt(2)).isTrue();
                } else {
                    assertThat(row.getInt(1)).isEqualTo(id == 2L ? 1 : 0);
                    assertThat(row.getLong(2)).isEqualTo(id == 2L ? 4294967295L : 255L);
                }
                if (id == 2L) {
                    assertThat(row.getDecimal(3, 20, 0).toBigDecimal()).isEqualTo(WIDE_MASK);
                    assertThat(row.getString(4).toString()).isEqualTo(WIDE_MASK.toPlainString());
                } else {
                    assertThat(row.isNullAt(3)).isTrue();
                    assertThat(row.isNullAt(4)).isTrue();
                }
            }
        }
        assertThat(ids).containsExactlyInAnyOrderElementsOf(expectedIds);
    }

    static void verifyIceberg(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap) throws Exception {
        var batch = batch();
        String name = "cdc-canal-bit-" + UUID.randomUUID();
        try (var catalog = openCatalog(db, warehouse, name); var peer = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "flag", Types.IntegerType.get()),
                    Types.NestedField.optional(3, "mask", Types.LongType.get()),
                    Types.NestedField.optional(4, "wide_mask", Types.DecimalType.of(20, 0)),
                    Types.NestedField.optional(5, "note", Types.StringType.get()));
            var id = TableIdentifier.of("raw", "events");
            var table = catalog.createTable(id, schema, PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var output = table.io().newOutputFile(table.location() + "/data/initial-" + UUID.randomUUID() + ".parquet");
            var writer = Parquet.writeData(output).schema(schema).createWriterFunc(GenericParquetWriter::create)
                    .withSpec(table.spec()).build();
            try (writer) {
                var row = GenericRecord.create(schema);
                row.setField("id", 1L);
                writer.write(row);
            }
            table.newAppend().appendFile(writer.toDataFile()).commit();
            long original = catalog.loadTable(id).currentSnapshot().snapshotId();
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
                if (id == 1L) {
                    assertThat(row.getField("flag")).isNull();
                    assertThat(row.getField("mask")).isNull();
                } else {
                    assertThat(row.getField("flag")).isEqualTo(id == 2L ? 1 : 0);
                    assertThat(row.getField("mask")).isEqualTo(id == 2L ? 4294967295L : 255L);
                }
                if (id == 2L) {
                    assertThat(row.getField("wide_mask")).isEqualTo(WIDE_MASK);
                    assertThat(row.getField("note").toString()).isEqualTo(WIDE_MASK.toPlainString());
                } else {
                    assertThat(row.getField("wide_mask")).isNull();
                    assertThat(row.getField("note")).isNull();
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

    // Generated from released Canal 1.1.8 FlatMessage using the provider's unsigned BIT values.
    private static CdcCheckpointPublicationIntegrationTest.RangeFixture batch() throws IOException {
        var time = Optional.of(Instant.ofEpochMilli(1700000000000L));
        return new CdcCheckpointPublicationIntegrationTest.RangeFixture(List.of(
                resource("/cdc/canal-bit-2.json"), resource("/cdc/canal-bit-3.json")),
                List.of(), 2, time, time, Integer.MAX_VALUE, "canal-json");
    }

    private static String resource(String path) throws IOException {
        try (var fixture = Objects.requireNonNull(CdcCanalBitPublicationIntegrationTest.class
                .getResourceAsStream(path), "official Canal fixture")) {
            return new String(fixture.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
