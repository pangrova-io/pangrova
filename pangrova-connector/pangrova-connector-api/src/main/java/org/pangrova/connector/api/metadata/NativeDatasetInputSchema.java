package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Objects;

/** Native-observed input schema and its immutable target physical fingerprint.
 * Ordinary inputs retain their existing physical shape; explicit managed media may transform it. */
@Experimental
public record NativeDatasetInputSchema(byte[] physicalSchemaSha256, byte[] arrowSchemaIpc) {
    private static final int MAX_SCHEMA_BYTES = 16 * 1024 * 1024;

    public NativeDatasetInputSchema {
        Objects.requireNonNull(physicalSchemaSha256, "physicalSchemaSha256");
        Objects.requireNonNull(arrowSchemaIpc, "arrowSchemaIpc");
        if (physicalSchemaSha256.length != 32 || arrowSchemaIpc.length == 0
                || arrowSchemaIpc.length > MAX_SCHEMA_BYTES) {
            throw new IllegalArgumentException("Native input requires bounded Arrow metadata and its physical fence");
        }
        physicalSchemaSha256 = physicalSchemaSha256.clone();
        arrowSchemaIpc = arrowSchemaIpc.clone();
    }

    @Override public byte[] physicalSchemaSha256() {
        return physicalSchemaSha256.clone();
    }

    @Override public byte[] arrowSchemaIpc() {
        return arrowSchemaIpc.clone();
    }
}
