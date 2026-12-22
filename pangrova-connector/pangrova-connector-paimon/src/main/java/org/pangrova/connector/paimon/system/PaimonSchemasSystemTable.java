package org.pangrova.connector.paimon.system;

import java.util.ArrayList;
import java.util.List;

import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorSystemTable;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.JsonSerdeUtil;

/**
 * Exposes Paimon schema evolution history via {@code table$schemas}.
 *
 * <p>Each row represents a schema version with its ID, field definitions,
 * partition keys, and primary keys.</p>
 */
public final class PaimonSchemasSystemTable implements ConnectorSystemTable {

    private static final List<String> COLUMNS = List.of(
            "schema_id", "fields", "partition_keys", "primary_keys");

    private final Table table;

    public PaimonSchemasSystemTable(Table table) {
        this.table = table;
    }

    @Override
    public List<String> columns() {
        return List.copyOf(COLUMNS);
    }

    @Override
    public List<TypedRow> rows() {
        if (!(table instanceof FileStoreTable fst)) {
            return List.of();
        }
        SchemaManager schemaManager = fst.schemaManager();
        List<TypedRow> rows = new ArrayList<>();
        for (TableSchema schema : schemaManager.listAll()) {
            // Match the official SDK SCHEMAS serialization, not Java's
            // collection toString (which is not a JSON arrays contract).
            rows.add(TypedRow.builder()
                    .putLong("schema_id", schema.id())
                    .putString("fields", JsonSerdeUtil.toFlatJson(schema.fields()))
                    .putString("partition_keys", JsonSerdeUtil.toFlatJson(schema.partitionKeys()))
                    .putString("primary_keys", JsonSerdeUtil.toFlatJson(schema.primaryKeys()))
                    .build());
        }
        return List.copyOf(rows);
    }
}
