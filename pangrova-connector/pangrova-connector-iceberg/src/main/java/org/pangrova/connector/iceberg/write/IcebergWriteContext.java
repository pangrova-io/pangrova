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
        Optional<String> issuedObjectUri,
        Optional<org.pangrova.protocol.catalog.IcebergIssuedWrite> issuedPartitionedAppend
) {

    public IcebergWriteContext {
        java.util.Objects.requireNonNull(issuedObjectUri);
        java.util.Objects.requireNonNull(issuedPartitionedAppend);
        if (issuedPartitionedAppend.isPresent()) {
            var allocation = issuedPartitionedAppend.orElseThrow();
            var roster = allocation.identityPartitions().orElseThrow();
            var fields = table.spec().fields();
            if (issuedObjectUri.isPresent() || table.spec().specId() != roster.specId() || fields.size() != 1
                    || fields.get(0).sourceId() != roster.sourceId() || fields.get(0).fieldId() != roster.fieldId()
                    || !fields.get(0).transform().isIdentity()
                    || !table.schema().findType(roster.sourceId()).equals(org.apache.iceberg.types.Types.LongType.get()))
                throw new IllegalArgumentException("Issued partition roster differs from the official table");
        }
        if (issuedObjectUri.isPresent() && table.spec().isPartitioned()) {
            throw new IllegalArgumentException("Issued Iceberg PageSink requires a single unpartitioned output");
        }
    }

    public IcebergWriteContext(Table table, Schema writeSchema, String schemaName, String tableName,
            Optional<Map<String,String>> encryptionProperties, Optional<String> issuedObjectUri) {
        this(table,writeSchema,schemaName,tableName,encryptionProperties,issuedObjectUri,Optional.empty());
    }

    /** Only the ordinary foreground PageSink obtains the issued per-partition DATA paths. */
    static IcebergWriteContext issuedPartitions(IcebergWriteContext ctx,
            org.pangrova.protocol.catalog.IcebergIssuedWrite allocation) {
        if(ctx.issuedObjectUri().isPresent() || ctx.issuedPartitionedAppend().isPresent())
            throw new IllegalArgumentException("Original sink already bound");
        return new IcebergWriteContext(ctx.table(),ctx.writeSchema(),ctx.schemaName(),ctx.tableName(),
                ctx.encryptionProperties(),Optional.empty(),Optional.of(allocation));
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
