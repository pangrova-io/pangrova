package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.Domain;
import org.pangrova.connector.api.metadata.table.ColumnHandle;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Real official Iceberg Parquet file statistics prune exact connector scalar bounds. */
class IcebergTypedPredicatePruningIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "events");
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "event_day", Types.DateType.get()),
            Types.NestedField.required(3, "captured", Types.TimestampNanoType.withoutZone()),
            Types.NestedField.required(4, "received", Types.TimestampType.withZone()),
            Types.NestedField.required(5, "clock", Types.TimeType.get()),
            Types.NestedField.required(6, "amount", Types.DecimalType.of(16, 4)));
    private static final LocalDate DAY = LocalDate.parse("1969-12-31");
    private static final LocalDateTime CAPTURED = LocalDateTime.parse("2026-12-09T08:30:00.123456789");
    private static final Instant RECEIVED = Instant.parse("2026-12-09T00:30:00.123456Z");
    private static final LocalTime CLOCK = LocalTime.parse("08:30:00.123456");
    private static final BigDecimal AMOUNT = new BigDecimal("-2.1234");
    private static final ColumnHandle EVENT_DAY = () -> "event_day";
    private static final ColumnHandle CAPTURED_AT = () -> "captured";
    private static final ColumnHandle RECEIVED_AT = () -> "received";
    private static final ColumnHandle EVENT_CLOCK = () -> "clock";
    private static final ColumnHandle EVENT_AMOUNT = () -> "amount";

    @TempDir Path warehouse;

    @Test
    void selectedSdkSnapshotPrunesExactTemporalAndDecimalParquetFiles() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        verify(() -> new HadoopCatalog(configuration, warehouse.toString()));
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs)
            throws Exception {
        long historical;
        try (var catalog = catalogs.get()) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TABLE, SCHEMA, PartitionSpec.unpartitioned(), Map.of("format-version", "3"));
            for (int i = 0; i < 4; i++) append(table, i);
            historical = table.currentSnapshot().snapshotId();
            append(table, 4);
        }
        try (var catalog = catalogs.get()) {
            var table = catalog.loadTable(TABLE);
            assertThat(table.currentSnapshot().snapshotId()).isNotEqualTo(historical);
            assertThat(fileCount(table, historical, Map.of())).isEqualTo(4);
            assertThat(fileCount(table, historical, Map.of(EVENT_DAY, equal(DAY)))).isEqualTo(2);
            assertThat(fileCount(table, historical, Map.of(EVENT_AMOUNT,
                    new Domain.InList(Set.of(AMOUNT, AMOUNT.add(BigDecimal.valueOf(2))))))).isEqualTo(2);
            Map<ColumnHandle, Domain> disjoint = Map.of(EVENT_AMOUNT, new Domain.RangeUnion(List.of(
                    new Domain.Range(null, AMOUNT.add(BigDecimal.ONE), false, false),
                    new Domain.Range(AMOUNT.add(BigDecimal.valueOf(3)), null, true, false))));
            assertThat(fileCount(table, historical, disjoint)).isEqualTo(2);
            var disjointIds = new ArrayList<Long>();
            var disjointPredicate = IcebergConstraintExpressions.fromConstraint(() -> disjoint, table.schema());
            try (var rows = IcebergGenerics.read(table).useSnapshot(historical).where(disjointPredicate).build()) {
                for (var row : rows) disjointIds.add((long) row.getField("id"));
            }
            assertThat(disjointIds).containsExactlyInAnyOrder(0L, 3L);
            assertThat(fileCount(table, historical, Map.of(CAPTURED_AT,
                    new Domain.Range(CAPTURED.plusNanos(1), CAPTURED.plusNanos(2), true, false)))).isEqualTo(1);
            assertThat(fileCount(table, historical, Map.of(RECEIVED_AT,
                    new Domain.Range(RECEIVED.plusNanos(1_000), RECEIVED.plusNanos(2_000), true, false))))
                    .isEqualTo(1);
            assertThat(fileCount(table, historical, Map.of(EVENT_CLOCK, equal(CLOCK.plusNanos(1_000)))))
                    .isEqualTo(1);
            Map<ColumnHandle, Domain> domains = Map.of(EVENT_DAY, equal(DAY), EVENT_AMOUNT,
                    equal(AMOUNT.add(BigDecimal.ONE)), CAPTURED_AT, equal(CAPTURED.plusNanos(1)));
            var predicate = IcebergConstraintExpressions.fromConstraint(() -> domains, table.schema());
            assertThat(fileCount(table, historical, domains)).isEqualTo(1);
            var ids = new ArrayList<Long>();
            try (var rows = IcebergGenerics.read(table).useSnapshot(historical).where(predicate).build()) {
                for (var row : rows) ids.add((long) row.getField("id"));
            }
            assertThat(ids).containsExactly(1L);
        }
    }

    private static long fileCount(Table table, long snapshot, Map<ColumnHandle, Domain> domains) throws Exception {
        var predicate = IcebergConstraintExpressions.fromConstraint(() -> domains, table.schema());
        var scan = table.newScan().useSnapshot(snapshot);
        if (predicate != null) scan = scan.filter(predicate);
        long count = 0;
        try (var files = scan.planFiles()) {
            for (var ignored : files) count++;
        }
        return count;
    }

    private static Domain.Range equal(Comparable<?> value) {
        return new Domain.Range(value, value, true, true);
    }

    private static void append(Table table, int id) throws Exception {
        var writer = Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).schema(table.schema()).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        var row = GenericRecord.create(table.schema());
        row.setField("id", (long) id);
        row.setField("event_day", DAY.plusDays(id / 2));
        row.setField("captured", CAPTURED.plusNanos(id));
        row.setField("received", OffsetDateTime.ofInstant(RECEIVED.plusNanos(id * 1_000L), ZoneOffset.UTC));
        row.setField("clock", CLOCK.plusNanos(id * 1_000L));
        row.setField("amount", AMOUNT.add(BigDecimal.valueOf(id)));
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        table.refresh();
    }
}
