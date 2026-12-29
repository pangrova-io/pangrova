package org.pangrova.connector.iceberg;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Reads ordinary current snapshot metadata and actual manifest metrics via the official Iceberg SDK. */
class IcebergOptionalSummaryStatisticsTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    @Test
    void formatV1WithoutOptionalSummaryRetainsManifestEvidenceAndPlanningStatistics() throws Exception {
        try (var fixture = new Fixture(1)) {
            Table selected = fixture.read(snapshot -> snapshot.remove("summary"));
            assertNull(selected.currentSnapshot().summary());
            assertMetrics(selected, -1, -1, -1);
        }
    }

    @Test
    void unavailableSummaryValuesDoNotBlockOrdinaryPlanningStatistics() throws Exception {
        try (var fixture = new Fixture(2)) {
            Table selected = fixture.read(snapshot -> summary(snapshot)
                    .put(SnapshotSummary.TOTAL_RECORDS_PROP, "unavailable")
                    .put(SnapshotSummary.TOTAL_FILE_SIZE_PROP, "9223372036854775808")
                    .put(SnapshotSummary.TOTAL_DATA_FILES_PROP, "-2"));
            assertMetrics(selected, -1, -1, -1);
        }
    }

    @Test
    void badOptionalMetricDoesNotHideOtherLegitimateSummaryCounts() throws Exception {
        try (var fixture = new Fixture(2)) {
            Table selected = fixture.read(snapshot -> summary(snapshot)
                    .put(SnapshotSummary.TOTAL_FILE_SIZE_PROP, "not-a-number"));
            assertMetrics(selected, 12, -1, 1);
        }
    }

    @Test
    void missingOneSummaryFieldAndLegitimateCountsRetainOriginalSemantics() throws Exception {
        try (var fixture = new Fixture(2)) {
            assertMetrics(fixture.read(snapshot -> {}), 12, 128, 1);
            Table selected = fixture.read(snapshot -> summary(snapshot).remove(SnapshotSummary.TOTAL_RECORDS_PROP));
            assertMetrics(selected, -1, 128, 1);
        }
    }

    @Test
    void negativeDataAndRowCountsAreUnknownRatherThanNegativeEstimates() throws Exception {
        try (var fixture = new Fixture(2)) {
            Table selected = fixture.read(snapshot -> summary(snapshot)
                    .put(SnapshotSummary.TOTAL_RECORDS_PROP, "-3")
                    .put(SnapshotSummary.TOTAL_FILE_SIZE_PROP, "-4"));
            assertMetrics(selected, -1, -1, 1);
        }
    }

    @Test
    void metadataOnlyEstimatesKeepMissingInvalidAndUnreconciledMetricsUnknown() throws Exception {
        try (var fixture = new Fixture(2)) {
            var missingRows = fixture.read(snapshot -> summary(snapshot).remove(SnapshotSummary.TOTAL_RECORDS_PROP));
            assertEquals(new TableStatistics(-1, 128),
                    IcebergStatisticsCollector.summaryEstimates(missingRows.currentSnapshot()));
            var badBytes = fixture.read(snapshot -> summary(snapshot)
                    .put(SnapshotSummary.TOTAL_FILE_SIZE_PROP, "9223372036854775808"));
            assertEquals(new TableStatistics(12, -1),
                    IcebergStatisticsCollector.summaryEstimates(badBytes.currentSnapshot()));
            var negative = fixture.read(snapshot -> summary(snapshot)
                    .put(SnapshotSummary.TOTAL_RECORDS_PROP, "-1")
                    .put(SnapshotSummary.TOTAL_FILE_SIZE_PROP, "-2"));
            assertEquals(TableStatistics.UNKNOWN,
                    IcebergStatisticsCollector.summaryEstimates(negative.currentSnapshot()));
        }
    }

    @Test
    void incrementalReadStatisticsDoNotUseEndSnapshotTotals() throws Exception {
        try (var fixture = new Fixture(2)) {
            Table selected = fixture.read(snapshot -> summary(snapshot)
                    .put(SnapshotSummary.TOTAL_RECORDS_PROP, "bad"));
            var incremental = handle(selected).withIncrementalRead(1L, selected.currentSnapshot().snapshotId());
            assertEquals(TableStatistics.UNKNOWN,
                    IcebergStatisticsCollector.planningStatistics(selected.currentSnapshot(), selected,
                            incremental, selected.schema()));
            assertEquals(TableStatistics.UNKNOWN,
                    IcebergStatisticsCollector.buildStatistics(selected.currentSnapshot(), selected, incremental));
        }
    }

    private static ObjectNode summary(ObjectNode snapshot) {
        return (ObjectNode) snapshot.get("summary");
    }

    private static void assertMetrics(Table selected, long rows, long bytes, long units) {
        var planning = IcebergStatisticsCollector.planningStatistics(selected.currentSnapshot(), selected,
                handle(selected), selected.schema());
        var detailed = IcebergStatisticsCollector.buildStatistics(selected.currentSnapshot(), selected, handle(selected));
        assertAll(
                () -> assertEquals(rows, planning.rowCount()),
                () -> assertEquals(bytes, planning.dataSize()),
                () -> assertEquals(units, planning.sourceWorkUnits()),
                () -> assertEquals(rows, detailed.rowCount()),
                () -> assertEquals(bytes, detailed.dataSize()),
                () -> assertEquals(units, detailed.sourceWorkUnits()),
                () -> assertEquals(TableStatistics.ColumnStatistics.UNKNOWN, planning.columnStats().get("id")),
                () -> assertEquals(0, detailed.columnStats().get("id").nullCount()),
                () -> assertEquals(7L, detailed.columnStats().get("id").min()),
                () -> assertEquals(9L, detailed.columnStats().get("id").max()));
    }

    private static IcebergTableHandle handle(Table selected) {
        var metadata = ((BaseTable) selected).operations().current();
        return new IcebergTableHandle("db", "t", selected.location(), Optional.empty(),
                SchemaParser.toJson(selected.schema()), PartitionSpecParser.toJson(selected.spec()),
                metadata.formatVersion(), selected.properties(), IcebergTableHandle.READ_MODE_FULL,
                0L, 0L, IcebergTableHandle.NO_LIMIT, metadata.metadataFileLocation(),
                TableMetadataParser.toJson(metadata));
    }

    private static final class Fixture implements AutoCloseable {
        private final InMemoryCatalog catalog = new InMemoryCatalog();
        private final Table table;

        Fixture(int version) {
            catalog.initialize("optional-summary", Map.of("warehouse", "memory://statistics/" + UUID.randomUUID()));
            catalog.createNamespace(Namespace.of("db"));
            table = catalog.createTable(TableIdentifier.of("db", "t"), SCHEMA, PartitionSpec.unpartitioned(),
                    Map.of("format-version", Integer.toString(version)));
            var metrics = new Metrics(12L, Map.of(1, 96L), Map.of(1, 12L), Map.of(1, 0L), null,
                    Map.of(1, Conversions.toByteBuffer(Types.LongType.get(), 7L)),
                    Map.of(1, Conversions.toByteBuffer(Types.LongType.get(), 9L)));
            // This metadata-only test writes real SDK manifest evidence; it never opens a data file.
            table.newAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/rows.parquet").withFileSizeInBytes(128)
                    .withMetrics(metrics).build()).commit();
            table.refresh();
        }

        Table read(Consumer<ObjectNode> change) throws IOException {
            var original = ((BaseTable) table).operations().current();
            ObjectNode metadata = (ObjectNode) JSON.readTree(TableMetadataParser.toJson(original));
            ObjectNode snapshot = (ObjectNode) metadata.withArray("snapshots").get(0);
            change.accept(snapshot);
            String location = table.location() + "/metadata/fixture-" + UUID.randomUUID() + ".metadata.json";
            try (var stream = table.io().newOutputFile(location).create()) {
                stream.write(JSON.writeValueAsBytes(metadata));
            }
            // Both production statistics entry points consume the real SDK parsed immutable metadata object.
            var selected = new BaseTable(new StaticTableOperations(location, table.io()), table.name());
            assertEquals(original.currentSnapshot().snapshotId(), selected.currentSnapshot().snapshotId());
            assertEquals(original.currentSnapshot().manifestListLocation(), selected.currentSnapshot().manifestListLocation());
            assertEquals(1, selected.currentSnapshot().dataManifests(selected.io()).size());
            return selected;
        }

        @Override
        public void close() throws IOException {
            catalog.close();
        }
    }
}
