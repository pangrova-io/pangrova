package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;

import java.util.Map;
import java.util.Optional;

/**
 * Immutable context for Iceberg write operations.
 * Groups the common parameters shared by all Iceberg page sinks.
 *
 * <p>Encryption properties (if present) are pre-resolved by the coordinator
 * and passed as opaque Parquet configuration entries. The connector does not
 * interact with key management directly.</p>
 */
public record IcebergWriteContext(
        Table table,
        Schema writeSchema,
        String schemaName,
        String tableName,
        Optional<Map<String, String>> encryptionProperties,
        Optional<String> issuedObjectUri
) {

    public IcebergWriteContext {
        java.util.Objects.requireNonNull(issuedObjectUri);
        if (issuedObjectUri.isPresent() && table.spec().isPartitioned()) {
            throw new IllegalArgumentException("Issued Iceberg PageSink requires a single unpartitioned output");
        }
    }

    /**
     * Convenience constructor for non-encrypted writes.
     */
    public IcebergWriteContext(Table table, Schema writeSchema, String schemaName, String tableName) {
        this(table, writeSchema, schemaName, tableName, Optional.empty(), Optional.empty());
    }

    /** Preserve ordinary encrypted/nonencrypted writer construction. */
    public IcebergWriteContext(Table table, Schema writeSchema, String schemaName, String tableName,
            Optional<Map<String, String>> encryptionProperties) {
        this(table, writeSchema, schemaName, tableName, encryptionProperties, Optional.empty());
    }

    static IcebergWriteContext issuedSingleFile(IcebergWriteContext ctx, String uri) {
        java.util.Objects.requireNonNull(uri);
        if (ctx.table().spec().isPartitioned() || ctx.issuedObjectUri().isPresent()) {
            throw new IllegalArgumentException("Issued Iceberg PageSink requires a single unpartitioned output");
        }
        return new IcebergWriteContext(ctx.table(), ctx.writeSchema(), ctx.schemaName(), ctx.tableName(),
                ctx.encryptionProperties(), Optional.of(uri));
    }
}
