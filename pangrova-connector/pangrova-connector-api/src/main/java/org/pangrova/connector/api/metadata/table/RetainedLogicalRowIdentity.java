package org.pangrova.connector.api.metadata.table;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

/** Exact accepted-base logical row identity metadata; never a Lance physical row address. */
@Experimental
public record RetainedLogicalRowIdentity(String tableId, long tableGeneration, String datasetUri,
        long baseVersion, String manifestFingerprint, int fieldId, String physicalSchemaSha256) {
    public static final int CONTRACT_VERSION = 1;
    public static final String FIELD_NAME = "_pangrova_logical_row_id";

    public RetainedLogicalRowIdentity {
        if (tableId == null || tableId.isBlank() || datasetUri == null || datasetUri.isBlank()
                || tableGeneration <= 0 || baseVersion <= 0 || fieldId < 0
                || !Sha256Digests.isSha256Hex(manifestFingerprint)
                || !Sha256Digests.isSha256Hex(physicalSchemaSha256)) {
            throw new IllegalArgumentException("Invalid exact retained logical row identity");
        }
    }
}
