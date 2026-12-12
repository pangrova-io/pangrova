package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.Domain;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ColumnHandle;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Real official SDK partition and file pruning uses exact typed scalar domains. */
class PaimonTypedPredicatePruningIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "events");
    private static final LocalDate DAY = LocalDate.parse("1969-12-31");
    private static final LocalDateTime CAPTURED = LocalDateTime.parse("2026-12-09T08:30:00.123456789");
    private static final Instant RECEIVED = Instant.parse("2026-12-09T00:30:00.123456789Z");
    private static final LocalDateTime CAPTURED_MICROS = LocalDateTime.parse("2026-12-09T08:30:00.123456");
    private static final Instant RECEIVED_MICROS = Instant.parse("2026-12-09T00:30:00.123456Z");
    private static final LocalTime CLOCK = LocalTime.parse("08:30:00.123");
    private static final BigDecimal AMOUNT = new BigDecimal("-2.1234");
    private static final ColumnHandle EVENT_DAY = () -> "event_day";
    private static final ColumnHandle CAPTURED_AT = () -> "captured";
    private static final ColumnHandle RECEIVED_AT = () -> "received";
    private static final ColumnHandle CAPTURED_MILLIONTH = () -> "captured_micros";
    private static final ColumnHandle RECEIVED_MILLIONTH = () -> "received_micros";
    private static final ColumnHandle EVENT_CLOCK = () -> "clock";
    private static final ColumnHandle EVENT_AMOUNT = () -> "amount";

    @TempDir java.nio.file.Path directory;

    @Test
    void selectedSdkSnapshotPrunesExactTypedPredicatesWithoutRounding() throws Exception {
        verify(() -> new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString())));
    }

    static void verify(Supplier<Catalog> catalogs) throws Exception {
        long historical;
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("event_day", DataTypes.DATE())
                    .column("captured", DataTypes.TIMESTAMP(9))
                    .column("received", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9))
                    .column("clock", DataTypes.TIME(3)).column("amount", DataTypes.DECIMAL(16, 4))
                    .column("captured_micros", DataTypes.TIMESTAMP(6))
                    .column("received_micros", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                    .partitionKeys("event_day").option("bucket", "-1").option("file.format", "parquet")
                    .option("compaction.min.file-num", "1000").build(), false);
            var table = reload(catalog);
            for (int i = 0; i < 4; i++) {
                append(table, i);
                table = reload(catalog);
            }
            historical = table.latestSnapshot().orElseThrow().id();
            append(table, 4);
        }
        try (var catalog = catalogs.get()) {
            var current = reload(catalog);
            assertThat(current.latestSnapshot().orElseThrow().id()).isGreaterThan(historical);
            var selected = current.copy(Map.of("scan.snapshot-id", Long.toString(historical)));
            var snapshot = current.snapshotManager().snapshot(historical);
            assertThat(fileCount(selected, snapshot, Map.of())).isEqualTo(4);
            assertThat(fileCount(selected, snapshot, Map.of(EVENT_DAY, equal(DAY)))).isEqualTo(2);
            assertThat(fileCount(selected, snapshot, Map.of(EVENT_AMOUNT,
                    new Domain.InList(Set.of(AMOUNT, AMOUNT.add(BigDecimal.valueOf(2))))))).isEqualTo(2);
            Map<ColumnHandle, Domain> disjoint = Map.of(EVENT_AMOUNT, new Domain.RangeUnion(List.of(
                    new Domain.Range(null, AMOUNT.add(BigDecimal.ONE), false, false),
                    new Domain.Range(AMOUNT.add(BigDecimal.valueOf(3)), null, true, false))));
            assertThat(fileCount(selected, snapshot, disjoint)).isEqualTo(2);
            var disjointPredicate = PaimonFilterBuilder.build(selected.rowType(), () -> disjoint);
            var disjointIds = new ArrayList<Long>();
            try (var rows = selected.newRead().createReader(budget().plan(selected, disjointPredicate, snapshot))
                    .toCloseableIterator()) {
                while (rows.hasNext()) disjointIds.add(rows.next().getLong(0));
            }
            assertThat(disjointIds).containsExactlyInAnyOrder(0L, 3L);
            assertThat(fileCount(selected, snapshot, Map.of(CAPTURED_MILLIONTH,
                    new Domain.Range(CAPTURED_MICROS.plusNanos(1_000), CAPTURED_MICROS.plusNanos(2_000),
                            true, false)))).isEqualTo(1);
            assertThat(fileCount(selected, snapshot, Map.of(RECEIVED_MILLIONTH,
                    equal(RECEIVED_MICROS.plusNanos(2_000))))).isEqualTo(1);
            Domain.Range capturedRange = new Domain.Range(CAPTURED.plusNanos(1), CAPTURED.plusNanos(2),
                    true, false);
            Domain.Range receivedRange = new Domain.Range(RECEIVED.plusNanos(1), RECEIVED.plusNanos(2),
                    true, false);
            // The official Parquet writer does not currently emit min/max at timestamp(9).
            // Keep the complete physical cohort; the exact SDK predicate must still match the same row.
            assertThat(fileCount(selected, snapshot, Map.of(CAPTURED_AT, capturedRange))).isEqualTo(4);
            assertThat(fileCount(selected, snapshot, Map.of(RECEIVED_AT, receivedRange))).isEqualTo(4);
            var timestampFilter = PaimonFilterBuilder.build(selected.rowType(), () -> Map.of(
                    CAPTURED_AT, capturedRange, RECEIVED_AT, receivedRange));
            var timestampIds = new ArrayList<Long>();
            try (var rows = selected.newRead().createReader(budget().plan(selected, timestampFilter, snapshot))
                    .toCloseableIterator()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    if (timestampFilter.test(row)) timestampIds.add(row.getLong(0));
                }
            }
            assertThat(timestampIds).containsExactly(1L);
            assertThat(fileCount(selected, snapshot, Map.of(EVENT_CLOCK, equal(CLOCK.plusNanos(1_000_000)))))
                    .isEqualTo(1);
            Map<ColumnHandle, Domain> filters = Map.of(EVENT_DAY, equal(DAY), EVENT_AMOUNT,
                    equal(AMOUNT.add(BigDecimal.ONE)), CAPTURED_AT, equal(CAPTURED.plusNanos(1)));
            var predicate = PaimonFilterBuilder.build(selected.rowType(), () -> filters);
            assertThat(predicate).isNotNull();
            var splits = budget().plan(selected, predicate, snapshot);
            assertThat(splits.stream().map(DataSplit.class::cast).flatMap(split -> split.dataFiles().stream()))
                    .hasSize(1);
            var ids = new ArrayList<Long>();
            try (var rows = selected.newRead().createReader(splits).toCloseableIterator()) {
                while (rows.hasNext()) ids.add(rows.next().getLong(0));
            }
            assertThat(ids).containsExactly(1L);
        }
    }

    private static long fileCount(FileStoreTable table, org.apache.paimon.Snapshot snapshot,
            Map<ColumnHandle, Domain> domains) {
        var predicate = PaimonFilterBuilder.build(table.rowType(), () -> domains);
        if (!domains.isEmpty()) assertThat(predicate).isNotNull();
        return budget().plan(table, predicate, snapshot).stream().map(DataSplit.class::cast)
                .mapToLong(split -> split.dataFiles().size()).sum();
    }

    private static PaimonScanBudget budget() {
        return new PaimonScanBudget(SplitPlanningBudget.standard(), () -> false, () -> () -> { }, 100);
    }

    private static Domain.Range equal(Comparable<?> value) {
        return new Domain.Range(value, value, true, true);
    }

    private static void append(FileStoreTable table, int id) throws Exception {
        var write = table.newBatchWriteBuilder();
        try (var writer = write.newWrite(); var commit = write.newCommit()) {
            writer.write(GenericRow.of((long) id, Math.toIntExact(DAY.plusDays(id / 2).toEpochDay()),
                    Timestamp.fromLocalDateTime(CAPTURED.plusNanos(id)),
                    Timestamp.fromInstant(RECEIVED.plusNanos(id)),
                    Math.toIntExact(CLOCK.toNanoOfDay() / 1_000_000 + id),
                    Decimal.fromBigDecimal(AMOUNT.add(BigDecimal.valueOf(id)), 16, 4),
                    Timestamp.fromLocalDateTime(CAPTURED_MICROS.plusNanos(id * 1_000L)),
                    Timestamp.fromInstant(RECEIVED_MICROS.plusNanos(id * 1_000L))));
            commit.commit(writer.prepareCommit());
        }
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }
}
