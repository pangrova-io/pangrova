package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.NativeWriteOperation;

import java.util.Objects;

/** Private metadata-only producer allocation, distinct from the ordinary Dataset physical schema fence. */
@Experimental
public record NativeOriginalArrowInputAllocation(
        NativeWriteAllocation output, byte[] logicalSchemaIpc,
        long maximumRows, long maximumObjectBytes, long maximumTotalBytes, int maximumObjects) {

    private static final long MIB = 1024L * 1024;
    private static final long MAX_ROWS = 4096;
    private static final long MAX_TOTAL_BYTES = 256 * MIB;
    private static final long MAX_SCHEMA_BYTES = 16 * MIB;
    private static final long MAX_OBJECT_BYTES = 64 * MIB - 64 * 1024;
    private static final int MAX_OBJECTS = 256;

    public NativeOriginalArrowInputAllocation {
        Objects.requireNonNull(output, "output");
        if (output.operation() != NativeWriteOperation.CREATE || output.readVersion() != 0) {
            throw new IllegalArgumentException("Original Arrow allocation requires the original Dataset CREATE");
        }
        Objects.requireNonNull(logicalSchemaIpc, "logicalSchemaIpc");
        if (logicalSchemaIpc.length == 0 || logicalSchemaIpc.length > MAX_SCHEMA_BYTES
                || maximumRows <= 0 || maximumRows > MAX_ROWS
                || maximumObjectBytes <= 0 || maximumObjectBytes > MAX_OBJECT_BYTES
                || maximumObjectBytes > maximumTotalBytes || maximumTotalBytes > MAX_TOTAL_BYTES
                || maximumObjects <= 0 || maximumObjects > MAX_OBJECTS) {
            throw new IllegalArgumentException("Original Arrow allocation requires bounded schema and producer grants");
        }
        logicalSchemaIpc = logicalSchemaIpc.clone();
    }

    @Override public byte[] logicalSchemaIpc() {
        return logicalSchemaIpc.clone();
    }

    public byte[] logicalSchemaSha256() {
        return Sha256Digests.sha256().digest(logicalSchemaIpc);
    }
}
