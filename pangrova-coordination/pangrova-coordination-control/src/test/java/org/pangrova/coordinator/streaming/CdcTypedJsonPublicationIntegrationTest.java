package org.pangrova.coordinator.streaming;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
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
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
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

/** Exact JSON data fidelity through the original durable CDC publication fixture and official SDKs. */
class CdcTypedJsonPublicationIntegrationTest {
    @TempDir Path warehouse;

    @Test
    void exactJsonNestedColumnsReachActualPreparedPaimonPublication() throws Exception {
        verifyPaimonTypedJsonPublication((PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    static void verifyPaimonTypedJsonPublication(PGSimpleDataSource db, Path warehouse) throws Exception {
        verifyPaimonTypedJsonPublication(db, warehouse, typedJsonBatch(), Optional.empty());
    }

    @Test
    void officialDebeziumDecimalsReachActualPreparedPaimonPublication() throws Exception {
        verifyPaimonDebeziumPublication((PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    static void verifyPaimonDebeziumPublication(PGSimpleDataSource db, Path warehouse) throws Exception {
        verifyPaimonTypedJsonPublication(db, warehouse, debeziumBatch(), Optional.empty());
    }

    static void verifyPaimonKafkaPublication(PGSimpleDataSource db, Path warehouse, String bootstrap) throws Exception {
        var batch = debeziumBatch();
        var broker = KafkaPublicationSource.produce(bootstrap, batch.payloads());
        verifyPaimonTypedJsonPublication(db, warehouse, batch, Optional.of(broker));
    }

    private static void verifyPaimonTypedJsonPublication(PGSimpleDataSource db, Path warehouse,
            CdcCheckpointPublicationIntegrationTest.RangeFixture batch, Optional<KafkaPublicationSource> broker)
            throws Exception {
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
                    .column("amount", DataTypes.DECIMAL(38, 6)).column("wide", DataTypes.DECIMAL(24, 0))
                    .column("tags", DataTypes.ARRAY(DataTypes.STRING()))
                    .column("weights", DataTypes.MAP(DataTypes.STRING(), DataTypes.DECIMAL(24, 6)))
                    .column("pose", DataTypes.ROW(DataTypes.FIELD(0, "x", DataTypes.DECIMAL(30, 18)),
                            DataTypes.FIELD(1, "valid", DataTypes.BOOLEAN())))
                    .option("bucket", "1").option("bucket-key", "id").option("file.format", "parquet").build();
            catalog.createTable(id, schema, false);
            var initial = currentPaimonTable(catalog, id);
            var builder = initial.newBatchWriteBuilder();
            try (var io = new org.apache.paimon.disk.IOManagerImpl(warehouse.resolve("initial-spill").toString());
                    var write = builder.newWrite(); var commit = builder.newCommit()) {
                write.withIOManager(io);
                write.write(org.apache.paimon.data.GenericRow.of(1L, null, null, null, null, null));
                commit.commit(write.prepareCommit());
            }
            long original = currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id();
            var metadata = new PaimonMetadata(catalog, CATALOG, new PaimonSplitRegistry());
            var reopened = new PaimonMetadata(peer, CATALOG, new PaimonSplitRegistry());
            var sinks = new PaimonPageSinkProvider(peer, warehouse.resolve("typed-spill").toString());
            var publication = verifyRangeMode(db, metadata, reopened, sinks, new PaimonOutputHandleCodec(),
                    "INSERT", batch, () -> currentPaimonTable(catalog, id).latestSnapshot().orElseThrow().id(),
                    OptionalInt.empty(), broker).orElseThrow();
            try (var observer = org.apache.paimon.catalog.CatalogFactory.createCatalog(context)) {
                var independent = currentPaimonTable(observer, id);
                var prior = independent.copy(Map.of("scan.snapshot-id", Long.toString(original))).newReadBuilder();
                try (var rows = prior.newRead().createReader(prior.newScan().plan()).toCloseableIterator()) {
                    assertThat(rows.next().getLong(0)).isEqualTo(1L);
                    assertThat(rows.hasNext()).isFalse();
                }
                var read = independent.copy(Map.of("scan.snapshot-id", Long.toString(publication.snapshot())))
                        .newReadBuilder();
                Set<Long> ids = new HashSet<>();
                try (var rows = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
                    while (rows.hasNext()) {
                        var row = rows.next();
                        assertThat(ids.add(row.getLong(0))).isTrue();
                        if (row.getLong(0) == 1L) {
                            for (int field = 1; field < 6; field++) assertThat(row.isNullAt(field)).isTrue();
                            continue;
                        }
                        if (row.getLong(0) == 3L) {
                            assertThat(row.getDecimal(1, 38, 6).toBigDecimal()).isEqualTo(
                                    new BigDecimal("12345678901234567890.123400"));
                            assertThat(row.getDecimal(2, 24, 0).toBigDecimal()).isEqualTo(
                                    new BigDecimal("18446744073709551615"));
                            for (int field = 3; field < 6; field++) assertThat(row.isNullAt(field)).isTrue();
                            continue;
                        }
                        assertThat(row.getLong(0)).isEqualTo(2L);
                        assertThat(row.getDecimal(1, 38, 6).toBigDecimal().equals(
                                new BigDecimal("12345678901234567890.123400"))).isTrue();
                        assertThat(row.getDecimal(2, 24, 0).toBigDecimal()).isEqualTo(
                                new BigDecimal("9223372036854775808"));
                        var tags = row.getArray(3);
                        assertThat(tags.size()).isEqualTo(3);
                        assertThat(tags.getString(0).toString()).isEqualTo("camera");
                        assertThat(tags.isNullAt(1)).isTrue();
                        assertThat(tags.getString(2).toString()).isEqualTo("lidar");
                        var weights = row.getMap(4);
                        Map<String, BigDecimal> actual = new HashMap<>();
                        for (int entry = 0; entry < weights.size(); entry++) {
                            var key = weights.keyArray().getString(entry).toString();
                            actual.put(key, weights.valueArray().isNullAt(entry) ? null
                                    : weights.valueArray().getDecimal(entry, 24, 6).toBigDecimal());
                        }
                        assertThat(actual).containsEntry("front", new BigDecimal("1.234500"))
                                .containsEntry("missing", null).hasSize(2);
                        var pose = row.getRow(5, 2);
                        assertThat(pose.getDecimal(0, 30, 18).toBigDecimal()).isEqualTo(
                                new BigDecimal("1.234567890123456789"));
                        assertThat(pose.getBoolean(1)).isTrue();
                    }
                }
                assertThat(ids).containsExactlyInAnyOrder(1L, 2L, 3L);
            }
        }
    }

    @Test
    void exactJsonNestedColumnsReachActualPreparedIcebergPublication() throws Exception {
        verifyIcebergTypedJsonPublication((PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    static void verifyIcebergTypedJsonPublication(PGSimpleDataSource db, Path warehouse) throws Exception {
        verifyIcebergTypedJsonPublication(db, warehouse, typedJsonBatch(), Optional.empty());
    }

    @Test
    void officialDebeziumDecimalsReachActualPreparedIcebergPublication() throws Exception {
        verifyIcebergDebeziumPublication((PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    static void verifyIcebergDebeziumPublication(PGSimpleDataSource db, Path warehouse) throws Exception {
        verifyIcebergTypedJsonPublication(db, warehouse, debeziumBatch(), Optional.empty());
    }

    static void verifyIcebergKafkaPublication(PGSimpleDataSource db, Path warehouse, String bootstrap) throws Exception {
        var batch = debeziumBatch();
        var broker = KafkaPublicationSource.produce(bootstrap, batch.payloads());
        verifyIcebergTypedJsonPublication(db, warehouse, batch, Optional.of(broker));
    }

    private static void verifyIcebergTypedJsonPublication(PGSimpleDataSource db, Path warehouse,
            CdcCheckpointPublicationIntegrationTest.RangeFixture batch, Optional<KafkaPublicationSource> broker)
            throws Exception {
        var name = "cdc-typed-" + UUID.randomUUID();
        try (var catalog = openCatalog(db, warehouse, name); var peer = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "amount", Types.DecimalType.of(38, 6)),
                    Types.NestedField.optional(3, "wide", Types.DecimalType.of(24, 0)),
                    Types.NestedField.optional(4, "tags", Types.ListType.ofOptional(7, Types.StringType.get())),
                    Types.NestedField.optional(5, "weights", Types.MapType.ofOptional(8, 9,
                            Types.StringType.get(), Types.DecimalType.of(24, 6))),
                    Types.NestedField.optional(6, "pose", Types.StructType.of(
                            Types.NestedField.optional(10, "x", Types.DecimalType.of(30, 18)),
                            Types.NestedField.optional(11, "valid", Types.BooleanType.get()))));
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
            long original = table.currentSnapshot().snapshotId();
            var publication = verifyRangeMode(db, new IcebergMetadata(catalog, CATALOG),
                    new IcebergMetadata(peer, CATALOG), new IcebergPageSinkProvider(peer),
                    new IcebergOutputHandleCodec(), "INSERT", batch, () -> {
                        table.refresh();
                        return table.currentSnapshot().snapshotId();
                    }, OptionalInt.empty(), broker).orElseThrow();
            try (var observer = openCatalog(db, warehouse, name)) {
                var independent = observer.loadTable(id);
                try (var rows = IcebergGenerics.read(independent).useSnapshot(original).build()) {
                    assertThat(rows).extracting(row -> row.getField("id")).containsExactly(1L);
                }
                Set<Long> ids = new HashSet<>();
                try (var rows = IcebergGenerics.read(independent).useSnapshot(publication.snapshot()).build()) {
                    for (var row : rows) {
                        long rowId = (Long) row.getField("id");
                        assertThat(ids.add(rowId)).isTrue();
                        if (rowId == 1L) {
                            for (String field : List.of("amount", "wide", "tags", "weights", "pose")) {
                                assertThat(row.getField(field)).isNull();
                            }
                            continue;
                        }
                        if (rowId == 3L) {
                            assertThat(row.getField("amount")).isEqualTo(new BigDecimal("12345678901234567890.123400"));
                            assertThat(row.getField("wide")).isEqualTo(new BigDecimal("18446744073709551615"));
                            for (String field : List.of("tags", "weights", "pose")) {
                                assertThat(row.getField(field)).isNull();
                            }
                            continue;
                        }
                        assertThat(rowId).isEqualTo(2L);
                        assertThat(row.getField("amount").equals(
                                new BigDecimal("12345678901234567890.123400"))).isTrue();
                        assertThat(row.getField("wide")).isEqualTo(new BigDecimal("9223372036854775808"));
                        assertThat(row.getField("tags")).isEqualTo(Arrays.asList("camera", null, "lidar"));
                        Map<String, BigDecimal> weights = new HashMap<>();
                        ((Map<?, ?>) row.getField("weights")).forEach((key, value) ->
                                weights.put(key.toString(), (BigDecimal) value));
                        assertThat(weights).containsEntry("front", new BigDecimal("1.234500"))
                                .containsEntry("missing", null).hasSize(2);
                        var pose = (Record) row.getField("pose");
                        assertThat(pose.getField("x")).isEqualTo(new BigDecimal("1.234567890123456789"));
                        assertThat(pose.getField("valid")).isEqualTo(true);
                    }
                }
                assertThat(ids).containsExactlyInAnyOrder(1L, 2L, 3L);
            }
        }
    }

    private static CdcCheckpointPublicationIntegrationTest.RangeFixture typedJsonBatch() {
        var time = Optional.of(Instant.ofEpochMilli(1700000000000L));
        return new CdcCheckpointPublicationIntegrationTest.RangeFixture(List.of("""
                {"type":"INSERT","database":"raw","table":"events","es":1700000000000,
                 "data":[{"id":2,"amount":12345678901234567890.123400,"wide":9223372036854775808,
                 "tags":["camera",null,"lidar"],"weights":{"front":1.234500,"missing":null},
                 "pose":{"x":1.234567890123456789,"valid":true}}]}
                """, """
                {"type":"INSERT","database":"raw","table":"events","es":1700000000000,
                 "sqlType":{"id":-5,"amount":3,"wide":3,"tags":12,"weights":12,"pose":12},
                 "mysqlType":{"id":"bigint","amount":"decimal(38,6)","wide":"bigint unsigned",
                 "tags":"json","weights":"json","pose":"json"},
                 "data":[{"id":"3","amount":"12345678901234567890.123400","wide":"18446744073709551615",
                 "tags":null,"weights":null,"pose":null}]}
                """), List.of(), 2, time, time);
    }

    // Generated by the actual Kafka Connect 3.7.0 JsonConverter using
    // DebeziumConnectDecimalTest.publicationMessage(), with decimal.format=BASE64.
    private static CdcCheckpointPublicationIntegrationTest.RangeFixture debeziumBatch() throws IOException {
        var time = Optional.of(Instant.ofEpochMilli(1700000000000L));
        try (var fixture = Objects.requireNonNull(CdcTypedJsonPublicationIntegrationTest.class
                .getResourceAsStream("/cdc/debezium-precise-decimal.json"), "official Debezium producer fixture")) {
            return new CdcCheckpointPublicationIntegrationTest.RangeFixture(List.of("""
                    {"op":"c","before":null,"source":{"db":"raw","table":"events","ts_ms":1700000000000},
                     "after":{"id":2,"amount":12345678901234567890.123400,"wide":9223372036854775808,
                     "tags":["camera",null,"lidar"],"weights":{"front":1.234500,"missing":null},
                     "pose":{"x":1.234567890123456789,"valid":true}}}
                    """, new String(fixture.readAllBytes(), StandardCharsets.UTF_8)),
                    List.of(), 2, time, time, Integer.MAX_VALUE, "debezium-json");
        }
    }

}
