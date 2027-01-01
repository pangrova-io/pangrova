package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;

import java.io.DataOutputStream;
import java.io.IOException;

/** The source admission fixes tenant, catalog and deployment. A rename changes only these names. */
@Internal
public record TableRenameTarget(String schema, String table) {
    public TableRenameTarget {
        if (schema.isBlank() || table.isBlank()) throw new IllegalArgumentException("Missing rename target");
    }

    void requireChange(String sourceSchema, String sourceTable) {
        if (schema.equals(sourceSchema) && table.equals(sourceTable)) {
            throw new IllegalArgumentException("Unchanged rename target");
        }
    }

    void writeTo(DataOutputStream out, int max) throws IOException {
        SourceCatalogIntentCodec.text(out, schema, max);
        SourceCatalogIntentCodec.text(out, table, max);
    }
}
