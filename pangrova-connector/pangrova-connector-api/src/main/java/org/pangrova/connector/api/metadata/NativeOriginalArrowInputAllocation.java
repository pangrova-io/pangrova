package org.pangrova.connector.api.metadata;

import org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits;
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
    private static final long MAX_SCHEMA_BYTES = 16 * MIB;

    public NativeOriginalArrowInputAllocation {
        Objects.requireNonNull(output, "output");
        boolean create = output.operation() == NativeWriteOperation.CREATE && output.readVersion() == 0;
        boolean append = output.operation() == NativeWriteOperation.APPEND && output.readVersion() > 0;
        if (!create && !append) {
            throw new IllegalArgumentException("Original Arrow allocation requires its original Dataset write");
        }
        Objects.requireNonNull(logicalSchemaIpc, "logicalSchemaIpc");
        if (logicalSchemaIpc.length == 0 || logicalSchemaIpc.length > MAX_SCHEMA_BYTES) {
            throw new IllegalArgumentException("Original Arrow allocation requires bounded schema");
        }
        new NativeOriginalInputLimits(maximumRows, maximumObjectBytes, maximumTotalBytes, maximumObjects);
        logicalSchemaIpc = logicalSchemaIpc.clone();
    }

    @Override public byte[] logicalSchemaIpc() {
        return logicalSchemaIpc.clone();
    }

    public NativeOriginalInputLimits limits() {
        return new NativeOriginalInputLimits(maximumRows, maximumObjectBytes, maximumTotalBytes, maximumObjects);
    }

    public byte[] logicalSchemaSha256() {
        return Sha256Digests.sha256().digest(logicalSchemaIpc);
    }
}
