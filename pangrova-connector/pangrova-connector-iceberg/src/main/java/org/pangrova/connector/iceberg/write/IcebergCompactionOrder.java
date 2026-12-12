package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderParser;
import org.apache.iceberg.Table;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.HexFormat;
import java.util.Objects;

/** A format-private planning contract; it does not qualify a physical execution owner. */
record IcebergCompactionOrder(String canonicalSortOrder) {
    static final IcebergCompactionOrder UNSORTED = new IcebergCompactionOrder("");

    IcebergCompactionOrder {
        Objects.requireNonNull(canonicalSortOrder);
    }

    static IcebergCompactionOrder sorted(Table table) {
        var order = table.sortOrder();
        if (order == null || order.isUnsorted()) {
            throw new IllegalArgumentException("A sorted compaction plan requires its original sort order");
        }
        SortOrder.checkCompatibility(order, table.schema());
        return new IcebergCompactionOrder(SortOrderParser.toJson(order));
    }

    boolean sorted() {
        return !canonicalSortOrder.isEmpty();
    }

    void requireTable(Table table) {
        var current = table.sortOrder();
        if (sorted()) {
            if (!equals(sorted(table))) {
                throw new IllegalStateException("Iceberg compaction sort order changed from its original plan");
            }
        } else if (current != null && !current.isUnsorted()) {
            throw new IllegalArgumentException("Iceberg plain compaction requires its original unsorted snapshot");
        }
    }

    byte[] digest() {
        return HexFormat.of().parseHex(Sha256Digests.sha256Hex(canonicalSortOrder));
    }
}
