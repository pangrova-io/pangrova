package org.pangrova.testing.integration.e2e.result;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.pangrova.types.value.TypedRow;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/** Independent physical-source oracle for the immutable local customer fixture. */
final class CustomerScanOracle {
    private static final Comparator<CustomerProjection> ORDER = Comparator
            .comparingLong(CustomerProjection::customerKey)
            .thenComparingLong(CustomerProjection::nationKey)
            .thenComparing(CustomerProjection::name);

    private CustomerScanOracle() {}

    /** The fixture uses non-null ASCII customer names and BIGINT keys. */
    record CustomerProjection(long customerKey, long nationKey, String name) {
        CustomerProjection {
            Objects.requireNonNull(name, "customer name");
        }
    }

    static List<CustomerProjection> readTop(Path warehouse, String schema, int limit) throws IOException {
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toUri().toString())) {
            return readTop(catalog.loadTable(TableIdentifier.of(schema, "customer")), limit);
        }
    }

    static List<CustomerProjection> readTop(Table table, int limit) throws IOException {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        var snapshot = Objects.requireNonNull(table.currentSnapshot(), "customer fixture snapshot");
        var scan = table.newScan().useSnapshot(snapshot.snapshotId())
                .select("c_custkey", "c_nationkey", "c_name");
        var projection = scan.schema();
        var observed = new ArrayList<CustomerProjection>();
        var paths = new HashSet<String>();
        try (var files = scan.planFiles()) {
            for (var task : files) {
                var file = task.file();
                String path = file.path().toString();
                // The generated test fixture is append-only local Parquet.
                // Do not silently read raw rows hidden by a delete file or
                // treat repeated physical tasks as additional logical rows.
                if (!task.deletes().isEmpty() || file.format() != FileFormat.PARQUET || !paths.add(path)) {
                    throw new IllegalStateException("Customer fixture does not have unique live Parquet files");
                }
                long rows = 0;
                try (CloseableIterable<Record> records = Parquet.read(table.io().newInputFile(path))
                        .project(projection)
                        .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(projection, fileSchema))
                        .build()) {
                    for (Record record : records) {
                        observed.add(new CustomerProjection(
                                ((Number) record.getField("c_custkey")).longValue(),
                                ((Number) record.getField("c_nationkey")).longValue(),
                                Objects.requireNonNull(record.getField("c_name"), "customer name").toString()));
                        rows++;
                    }
                }
                if (rows != file.recordCount()) {
                    throw new IllegalStateException("Customer fixture Parquet rows differ from committed metadata");
                }
            }
        }
        return observed.stream().sorted(ORDER).limit(limit).toList();
    }

    /** Preserve the actual result order, duplicates and every projected value. */
    static List<CustomerProjection> project(List<TypedRow> rows) {
        return rows.stream().map(row -> new CustomerProjection(
                row.getLong("c_custkey"), row.getLong("c_nationkey"), row.getString("c_name"))).toList();
    }
}
