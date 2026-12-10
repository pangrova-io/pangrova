package org.pangrova.coordinator.streaming;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.write.IcebergPageSinkProvider;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.CATALOG;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.openCatalog;
import static org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.verifyRangeMode;

/** Official v3 nested write-default semantics across durable CDC publication and snapshot reopening. */
class CdcNestedDefaultPublicationIntegrationTest {
    @Test
    void officialNestedDefaultsReachActualIcebergPublication(@TempDir Path warehouse) throws Exception {
        verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(), warehouse, Optional.empty());
    }

    static void verifyIceberg(PGSimpleDataSource db, Path warehouse, Optional<String> bootstrap) throws Exception {
        String name = "cdc-nested-default-" + UUID.randomUUID();
        var id = TableIdentifier.of("raw", "events");
        try (var catalog = openCatalog(db, warehouse, name); var peer = openCatalog(db, warehouse, name)) {
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "profile",
                            Types.StructType.of(Types.NestedField.required(3, "count", Types.IntegerType.get()),
                                    Types.NestedField.optional("label").withId(4).ofType(Types.StringType.get())
                                            .withInitialDefault("initial").withWriteDefault("ready").build())));
            var table = catalog.createTable(id, schema, PartitionSpec.unpartitioned(), Map.of("format-version", "3"));
            seed(table);
            long original = catalog.loadTable(id).currentSnapshot().snapshotId();
            var batch = batch();
            var source = bootstrap.isPresent()
                    ? Optional.of(KafkaPublicationSource.produce(bootstrap.orElseThrow(), batch.payloads()))
                    : Optional.<KafkaPublicationSource>empty();
            long published = verifyRangeMode(db, new IcebergMetadata(catalog, CATALOG),
                    new IcebergMetadata(peer, CATALOG), new IcebergPageSinkProvider(peer),
                    new IcebergOutputHandleCodec(), "INSERT", batch,
                    () -> catalog.loadTable(id).currentSnapshot().snapshotId(), OptionalInt.empty(), source)
                    .orElseThrow().snapshot();
            try (var observer = openCatalog(db, warehouse, name)) {
                var independent = observer.loadTable(id);
                assertThat(independent.schema().findField("profile.label").writeDefault()).isEqualTo("ready");
                var old = read(independent, original);
                assertThat(old).containsOnlyKeys(1L);
                assertThat(old.get(1L).getField("profile")).isNull();
                assertPublishedRows(read(independent, published));
            }
        }
    }

    private static void seed(Table table) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/initial-" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", 1L);
            row.setField("profile", null);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static Map<Long, Record> read(Table table, long snapshot) throws IOException {
        Map<Long, Record> result = new HashMap<>();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : rows) {
                assertThat(result.put((Long) row.getField("id"), row.copy())).isNull();
            }
        }
        return result;
    }

    private static void assertPublishedRows(Map<Long, Record> rows) {
        assertThat(rows).containsOnlyKeys(1L, 2L, 3L, 4L);
        assertThat(rows.get(1L).getField("profile")).isNull();
        for (long id : List.of(2L, 3L, 4L)) {
            var nested = (Record) rows.get(id).getField("profile");
            assertThat(nested.getField("count")).isEqualTo(7);
            assertThat(nested.getField("label")).isEqualTo(id == 2 ? "ready" : id == 3 ? null : "actual");
        }
    }

    private static CdcCheckpointPublicationIntegrationTest.RangeFixture batch() throws IOException {
        var time = Optional.of(Instant.ofEpochMilli(1700000000000L));
        return new CdcCheckpointPublicationIntegrationTest.RangeFixture(List.of(
                resource("2"), resource("3"), resource("4")), List.of(), 3,
                time, time, Integer.MAX_VALUE, "debezium-json");
    }

    // Exact Kafka Connect 3.7 producer bytes from DebeziumConnectNestedDefaultTest.publicationMessage(id).
    private static String resource(String id) throws IOException {
        try (var input = Objects.requireNonNull(CdcNestedDefaultPublicationIntegrationTest.class
                .getResourceAsStream("/cdc/debezium-nested-default-" + id + ".json"))) {
            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
