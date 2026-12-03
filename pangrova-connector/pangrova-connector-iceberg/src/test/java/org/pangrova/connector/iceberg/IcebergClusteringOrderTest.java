package org.pangrova.connector.iceberg;

import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.clustering.ClusteringMaintenance.PartitionTerm;
import org.pangrova.connector.api.enums.PartitionLiteralKind;
import org.pangrova.connector.api.enums.ClusteringMode;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergClusteringOrderTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "x", Types.LongType.get()),
            Types.NestedField.optional(2, "y", Types.LongType.get()));

    @Test
    void interleavesBothAxesAndOrdersSignedValuesAndNulls() {
        Record nearX = row(1L, 0L);
        Record nearY = row(0L, 3L);
        Record negative = row(-1L, 0L);
        Record nullAxis = row(null, 2L);
        List<Record> rows = new ArrayList<>(List.of(nullAxis, nearY, nearX, negative));
        var declaration = new IcebergClusteringOrder(ClusteringMode.INTERLEAVE, SCHEMA.columns(), "test");

        declaration.interleave(rows);

        assertThat(rows).containsExactly(negative, nearX, nearY, nullAxis);
    }

    @Test
    void tokenUsesExactFieldIdsTypesAndRevisionAndRejectsUnknownFields() throws Exception {
        var schema = new Schema(Types.NestedField.optional(1, "key", Types.StringType.get()),
                Types.NestedField.optional(2, "day", Types.DateType.get()),
                Types.NestedField.optional(3, "quantity", Types.DecimalType.of(7, 2)),
                Types.NestedField.optional(4, "other", Types.LongType.get()));
        var spec = org.apache.iceberg.PartitionSpec.builderFor(schema).identity("day")
                .identity("key").identity("quantity").build();
        try (var catalog = new org.apache.iceberg.inmemory.InMemoryCatalog()) {
            catalog.initialize("scope", java.util.Map.of("warehouse", "memory://warehouse"));
            var ns = org.apache.iceberg.catalog.Namespace.of("db");
            catalog.createNamespace(ns);
            var table = catalog.createTable(org.apache.iceberg.catalog.TableIdentifier.of(ns, "typed"), schema, spec);
            var terms = List.of(new PartitionTerm("key", PartitionLiteralKind.NULL, ""),
                    new PartitionTerm("day", PartitionLiteralKind.DATE, "2025-01-02"),
                    new PartitionTerm("quantity", PartitionLiteralKind.DECIMAL, "-4.00"));
            String token = IcebergReclusterScope.bind(table, "rev1", terms);
            assertThat(IcebergReclusterScope.current("rev1", token)).isTrue();
            assertThat(IcebergReclusterScope.current("rev2", token)).isFalse();
            assertThat(IcebergReclusterScope.filter(table, "rev1", token).op())
                    .isEqualTo(org.apache.iceberg.expressions.Expression.Operation.AND);
            assertThatThrownBy(() -> IcebergReclusterScope.filter(table, "rev2", token)).hasMessageContaining("changed");
            assertThatThrownBy(() -> IcebergReclusterScope.bind(table, "rev1", List.of(terms.get(0), terms.get(0))))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> IcebergReclusterScope.bind(table, "rev1",
                    List.of(new PartitionTerm("other", PartitionLiteralKind.INTEGER, "2")))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> IcebergReclusterScope.bind(table, "rev1",
                    List.of(new PartitionTerm("day", PartitionLiteralKind.STRING, "2025-01-02")))).isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static Record row(Long x, Long y) {
        Record row = GenericRecord.create(SCHEMA);
        row.setField("x", x);
        row.setField("y", y);
        return row;
    }
}
