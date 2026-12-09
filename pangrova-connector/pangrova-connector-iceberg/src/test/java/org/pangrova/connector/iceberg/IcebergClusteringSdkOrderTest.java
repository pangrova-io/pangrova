package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.clustering.ClusteringMaintenance;
import org.pangrova.connector.api.enums.ClusteringMode;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Real independently opened connector catalog clients and the official SDK's typed sort semantics. */
class IcebergClusteringSdkOrderTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "event_date", Types.DateType.get()),
            Types.NestedField.optional(3, "event_time", Types.TimeType.get()),
            Types.NestedField.optional(4, "event_ts", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(5, "event_tz", Types.TimestampType.withZone()),
            Types.NestedField.optional(6, "fixed_key", Types.FixedType.ofLength(2)));
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "events");
    private static final SchemaTableName NAME = new SchemaTableName("db", "events");
    private static final List<String> COLUMNS = List.of(
            "event_date", "event_time", "event_ts", "event_tz", "fixed_key", "id");
    private static final List<Long> SORTED = List.of(6L, 1L, 2L, 3L, 4L, 5L, 7L, 8L);
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "writer"; }
        @Override public Optional<String> getCatalog() { return Optional.of("recluster"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir Path warehouse;

    @Test
    void linearConnectorUsesOfficialDateTimeAndFixedKeyOrdering() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        verify(() -> new HadoopCatalog(new Configuration(), warehouse.toString()));
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs)
            throws Exception {
        try (var first = catalogs.get(); var second = catalogs.get()) {
            first.createNamespace(Namespace.of("db"));
            var table = first.buildTable(TABLE, SCHEMA).withProperty("format-version", "2").create();
            append(table, 8, 3, 6, 2);
            append(table, 5, 1, 7, 4);
            long original = table.currentSnapshot().snapshotId();
            assertThat(rows(table, original)).containsExactlyInAnyOrderElementsOf(SORTED);
            var originalValues = values(table, original);
            newMaintenance(first).setOrder(COLUMNS, ClusteringMode.LINEAR, () -> {});
            var planner = newMaintenance(first);
            var worker = newMaintenance(second);
            String revision = planner.revision();
            UUID run = UUID.randomUUID();

            var result = planner.rewrite(run, revision, (expected, active) -> {
                UUID attempt = UUID.randomUUID();
                var staged = worker.stage(expected, attempt, active);
                assertThat(staged).hasSize(1);
                verifyPhysicalOrder(second.loadTable(TABLE), staged);
                return new ClusteringMaintenance.StagedRewrite(attempt, staged);
            }, () -> {});
            assertThat(result).isPresent();
            assertThat(worker.reconcile(run, revision, () -> {}).snapshot()).isEqualTo(result);
            try (var independentlyOpened = catalogs.get()) {
                var published = independentlyOpened.loadTable(TABLE);
                assertThat(published.currentSnapshot().parentId()).isEqualTo(original);
                assertThat(rows(published, original)).containsExactlyInAnyOrderElementsOf(SORTED);
                assertThat(rows(published, result.orElseThrow())).containsExactlyInAnyOrderElementsOf(SORTED);
                assertThat(values(published, original)).containsExactlyInAnyOrderElementsOf(originalValues);
                assertThat(values(published, result.orElseThrow())).containsExactlyInAnyOrderElementsOf(originalValues);
                var status = newMaintenance(independentlyOpened).status();
                assertThat(status.mode()).isEqualTo(ClusteringMode.LINEAR);
                assertThat(status.columns()).isEqualTo(COLUMNS);
                assertThat(status.totalFiles()).isEqualTo(1);
                assertThat(status.clusteredFiles()).isEqualTo(1);
            }
        }
    }

    private static ClusteringMaintenance newMaintenance(Catalog catalog) {
        var metadata = new IcebergMetadata(catalog, "recluster");
        return metadata.clusteringMaintenance(SESSION, metadata.getTableHandle(SESSION, NAME)).orElseThrow();
    }

    private static void verifyPhysicalOrder(Table table, List<String> staged) {
        try {
            var file = (DataFile) JsonUtil.parse(staged.get(0),
                    node -> ContentFileParser.fromJson(node, table.spec()));
            assertThat(file.sortOrderId()).isEqualTo(table.sortOrder().orderId());
            var ids = new ArrayList<Long>();
            try (CloseableIterable<Record> reader = Parquet.read(table.io().newInputFile(file.location()))
                    .project(SCHEMA).createReaderFunc(type -> GenericParquetReaders.buildReader(SCHEMA, type)).build()) {
                for (Record row : reader) ids.add((Long) row.getField("id"));
            }
            assertThat(ids).containsExactlyElementsOf(SORTED);
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private static void append(Table table, long... ids) throws IOException {
        var writer = Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).schema(SCHEMA).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (long id : ids) writer.write(row(id));
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static Record row(long id) {
        var row = GenericRecord.create(SCHEMA);
        row.setField("id", id);
        row.setField("event_date", id == 8 ? null : LocalDate.parse(id == 6 ? "2025-12-31" : "2026-01-01"));
        row.setField("event_time", id == 7 ? null : LocalTime.parse(id == 1 ? "08:00" : "09:00"));
        row.setField("event_ts", LocalDateTime.parse(id == 2 ? "2026-01-01T08:00" : "2026-01-01T09:00"));
        row.setField("event_tz", OffsetDateTime.parse(id == 3 ? "2026-01-01T09:00+02:00" : "2026-01-01T09:00+01:00"));
        row.setField("fixed_key", HexFormat.of().parseHex(id == 5 ? "8000" : "00ff"));
        return row;
    }

    private static List<String> values(Table table, long snapshot) throws IOException {
        var values = new ArrayList<String>();
        try (var reader = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (Record row : reader) {
                values.add(row.getField("id") + ":" + row.getField("event_date") + ":" + row.getField("event_time")
                        + ":" + row.getField("event_ts") + ":" + row.getField("event_tz")
                        + ":" + HexFormat.of().formatHex((byte[]) row.getField("fixed_key")));
            }
        }
        return values;
    }

    private static List<Long> rows(Table table, long snapshot) throws IOException {
        var ids = new ArrayList<Long>();
        try (var reader = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (Record row : reader) ids.add((Long) row.getField("id"));
        }
        return ids;
    }
}
