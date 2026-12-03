package org.pangrova.testing.integration.e2e.result;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.testkit.TestDataGenerator;
import org.pangrova.types.value.TypedRow;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Real local Iceberg SDK/Parquet fixture oracle; no Native E2E substitute. */
class CustomerScanOracleTest {
    private static final String SCHEMA = "default";
    private static final Schema CUSTOMER_SCHEMA = new Schema(
            Types.NestedField.required(1, "c_custkey", Types.LongType.get()),
            Types.NestedField.required(2, "c_name", Types.StringType.get()),
            Types.NestedField.required(3, "c_nationkey", Types.LongType.get()));

    @TempDir
    Path warehouse;

    @Test
    void exactGeneratedCustomerFixtureHasTheObservedKeyTieAndDeterministicTop50() throws Exception {
        List<TypedRow> source = new TestDataGenerator().generateTable("customer", 100);
        var counts = source.stream().collect(Collectors.groupingBy(
                row -> row.getLong("c_custkey"), Collectors.counting()));
        assertThat(counts).hasSize(50).allSatisfy((key, count) -> assertThat(count).isEqualTo(2L));
        assertThat(source.stream().filter(row -> row.getLong("c_custkey") == 1L)
                .map(row -> row.getLong("c_nationkey")).toList()).containsExactly(24L, 3L);

        var original = new ArrayList<>(source.subList(0, 50));
        Collections.reverse(original);
        try (var catalog = createCatalog()) {
            Table table = createCustomer(catalog);
            // Persistent files and row order deliberately oppose the requested
            // global order. Both copies of each key remain in the snapshot.
            append(table, "second", source.subList(50, 100));
            append(table, "first", original);
        }
        List<CustomerScanOracle.CustomerProjection> expected = source.stream()
                .sorted(Comparator.comparingLong((TypedRow row) -> row.getLong("c_custkey"))
                        .thenComparingLong(row -> row.getLong("c_nationkey"))
                        .thenComparing(row -> row.getString("c_name")))
                .limit(50)
                .map(row -> new CustomerScanOracle.CustomerProjection(
                        row.getLong("c_custkey"), row.getLong("c_nationkey"), row.getString("c_name")))
                .toList();
        var actual = CustomerScanOracle.readTop(warehouse, SCHEMA, 50);
        assertThat(actual).containsExactlyElementsOf(expected);
        assertThat(actual.subList(0, 2)).containsExactly(
                new CustomerScanOracle.CustomerProjection(1, 3, "val_860"),
                new CustomerScanOracle.CustomerProjection(1, 24, "val_1130"));
    }

    @Test
    void completeTupleOrderingPreservesIdenticalRowsAndLimitBoundary() throws Exception {
        var laterName = row(1, 3, "z");
        var earlierName = row(1, 3, "a");
        var nextNation = row(1, 4, "a");
        try (var catalog = createCatalog()) {
            Table table = createCustomer(catalog);
            append(table, "first", List.of(laterName, earlierName));
            append(table, "second", List.of(nextNation, earlierName, row(2, 1, "a")));
        }
        var a = new CustomerScanOracle.CustomerProjection(1, 3, "a");
        var z = new CustomerScanOracle.CustomerProjection(1, 3, "z");
        assertThat(CustomerScanOracle.readTop(warehouse, SCHEMA, 2)).containsExactly(a, a);
        assertThat(CustomerScanOracle.readTop(warehouse, SCHEMA, 3)).containsExactly(a, a, z);
        // The result projection itself must never normalize the engine order.
        assertThat(CustomerScanOracle.project(List.of(laterName, earlierName, earlierName)))
                .containsExactly(z, a, a);
    }

    private HadoopCatalog createCatalog() {
        var catalog = new HadoopCatalog(new Configuration(), warehouse.toUri().toString());
        catalog.createNamespace(Namespace.of(SCHEMA));
        return catalog;
    }

    private static Table createCustomer(HadoopCatalog catalog) {
        return catalog.createTable(TableIdentifier.of(SCHEMA, "customer"), CUSTOMER_SCHEMA,
                PartitionSpec.unpartitioned());
    }

    private static TypedRow row(long key, long nation, String name) {
        return TypedRow.builder().putRaw("c_custkey", key).putRaw("c_nationkey", nation)
                .putRaw("c_name", name).build();
    }

    private static void append(Table table, String name, List<TypedRow> rows) throws IOException {
        DataWriter<Record> writer = Parquet.writeData(
                        table.io().newOutputFile(table.location() + "/data/" + name + ".parquet"))
                .schema(table.schema()).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (TypedRow row : rows) {
                var record = GenericRecord.create(table.schema());
                record.setField("c_custkey", row.getLong("c_custkey"));
                record.setField("c_nationkey", row.getLong("c_nationkey"));
                record.setField("c_name", row.getString("c_name"));
                writer.write(record);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
