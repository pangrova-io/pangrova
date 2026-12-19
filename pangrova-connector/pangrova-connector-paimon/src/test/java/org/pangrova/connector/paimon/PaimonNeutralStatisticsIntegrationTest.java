package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.stats.ColStats;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Real SDK ANALYZE bounds must be neutral values at the connector statistics SPI. */
class PaimonNeutralStatisticsIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "metrics");
    private static final SchemaTableName NAME = new SchemaTableName("db", "metrics");
    private static final BigDecimal FIRST_AMOUNT = new BigDecimal("-2.123456");
    private static final BigDecimal LAST_AMOUNT = new BigDecimal("12.345678");
    private static final LocalDateTime FIRST_TIME = LocalDateTime.parse("2026-12-09T08:30:00.123456");
    private static final LocalDateTime LAST_TIME = LocalDateTime.parse("2026-12-09T08:30:00.654321");
    private static final int FIRST_DAY = Math.toIntExact(LocalDate.of(2026, 12, 8).toEpochDay());
    private static final int LAST_DAY = FIRST_DAY + 1;
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metrics"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir java.nio.file.Path directory;

    @Test
    void exactSdkAnalyzedBoundsDetachToNeutralPlannerTypes() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        verify(() -> new FileSystemCatalog(new LocalFileIO(), warehouse));
    }

    static void verify(Supplier<Catalog> catalogs) throws Exception {
        long analyzed;
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("label", DataTypes.STRING()).column("amount", DataTypes.DECIMAL(18, 6))
                    .column("event_time", DataTypes.TIMESTAMP(6)).column("event_day", DataTypes.DATE())
                    .column("clock", DataTypes.TIME(3))
                    .option("bucket", "-1").option("file.format", "parquet").build(), false);
            var table = reload(catalog);
            var writer = table.newBatchWriteBuilder();
            try (var data = writer.newWrite(); var commit = writer.newCommit()) {
                data.write(GenericRow.of(1L, BinaryString.fromString("alpha"),
                        Decimal.fromBigDecimal(FIRST_AMOUNT, 18, 6), Timestamp.fromLocalDateTime(FIRST_TIME),
                        FIRST_DAY, 123));
                data.write(GenericRow.of(2L, BinaryString.fromString("zeta"),
                        Decimal.fromBigDecimal(LAST_AMOUNT, 18, 6), Timestamp.fromLocalDateTime(LAST_TIME),
                        LAST_DAY, 789));
                commit.commit(data.prepareCommit());
            }
            table = reload(catalog);
            var original = table.latestSnapshot().orElseThrow();
            verifyRows(table);
            Map<String, ColStats<?>> statistics = Map.of(
                    "id", ColStats.newColStats(0, 2L, 1L, 2L, 0L, 8L, 8L),
                    "label", ColStats.newColStats(1, 2L, BinaryString.fromString("alpha"),
                            BinaryString.fromString("zeta"), 0L, 4L, 5L),
                    "amount", ColStats.newColStats(2, 2L, Decimal.fromBigDecimal(FIRST_AMOUNT, 18, 6),
                            Decimal.fromBigDecimal(LAST_AMOUNT, 18, 6), 0L, 8L, 8L),
                    "event_time", ColStats.newColStats(3, 2L, Timestamp.fromLocalDateTime(FIRST_TIME),
                            Timestamp.fromLocalDateTime(LAST_TIME), 0L, 12L, 12L),
                    "event_day", ColStats.newColStats(4, 2L, FIRST_DAY, LAST_DAY, 0L, 4L, 4L),
                    "clock", ColStats.newColStats(5, 2L, 123, 789, 0L, 4L, 4L));
            try (var commit = table.newCommit("actual-analyze")) {
                commit.updateStatistics(new Statistics(original.id(), table.schema().id(), 2L, 80L, statistics));
            }
            analyzed = reload(catalog).latestSnapshot().orElseThrow().id();
        }
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            var table = reload(catalog);
            var snapshot = table.latestSnapshot().orElseThrow();
            assertThat(snapshot.id()).isEqualTo(analyzed);
            var sdk = table.store().newStatsFileHandler().readStats(snapshot).orElseThrow().colStats();
            assertThat(sdk.get("label").min().orElseThrow()).isInstanceOf(BinaryString.class);
            assertThat(sdk.get("amount").min().orElseThrow()).isInstanceOf(Decimal.class);
            assertThat(sdk.get("event_time").min().orElseThrow()).isInstanceOf(Timestamp.class);
            var metadata = new PaimonMetadata(catalog, "metrics", registry);
            var selected = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION, NAME));
            assertThat(selected.statistics().rowCount()).isEqualTo(2);
            assertThat(metadata.getTableStatistics(SESSION, selected.handle())).isEqualTo(selected.statistics());
            var bounds = selected.statistics().columnStats();
            assertBound(bounds.get("id"), 1L, 2L);
            assertBound(bounds.get("label"), "alpha", "zeta");
            assertBound(bounds.get("amount"), FIRST_AMOUNT, LAST_AMOUNT);
            assertBound(bounds.get("event_time"), FIRST_TIME, LAST_TIME);
            assertBound(bounds.get("event_day"), FIRST_DAY, LAST_DAY);
            assertBound(bounds.get("clock"), 123, 789);
            metadata.validateReadBinding(SESSION, selected);
        }
    }

    private static void assertBound(TableStatistics.ColumnStatistics value, Comparable<?> min, Comparable<?> max) {
        assertThat(value.min()).isEqualTo(min);
        assertThat(value.max()).isEqualTo(max);
        assertThat(value.min().getClass().getClassLoader()).isNull();
        assertThat(value.max().getClass().getClassLoader()).isNull();
        assertThat(value.ndv()).isEqualTo(2);
        assertThat(value.nullCount()).isZero();
    }

    private static void verifyRows(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        var observed = new ArrayList<List<Object>>();
        try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                observed.add(List.of(row.getLong(0), row.getString(1).toString(),
                        row.getDecimal(2, 18, 6).toBigDecimal(), row.getTimestamp(3, 6).toLocalDateTime(),
                        row.getInt(4), row.getInt(5)));
            }
        }
        assertThat(observed).containsExactlyInAnyOrder(
                List.of(1L, "alpha", FIRST_AMOUNT, FIRST_TIME, FIRST_DAY, 123),
                List.of(2L, "zeta", LAST_AMOUNT, LAST_TIME, LAST_DAY, 789));
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }
}
