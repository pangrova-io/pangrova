package org.pangrova.connector.api.write;

import org.pangrova.common.crypto.Sha256Digests;

/**
 * A connector-certified identity for an empty table's initially allocated writer.
 * This digest describes the native allocation, not authority to create, write or publish it.
 * The caller must also hold the original tenant, deployment, name and issued attempt.
 */
@org.pangrova.common.api.annotation.Experimental(reason = "Original connector first-write layout")
public record InitialWriteIdentity(String sha256) {
    public InitialWriteIdentity {
        Sha256Digests.requireSha256(sha256, "initial write identity");
        sha256 = sha256.toLowerCase(java.util.Locale.ROOT);
        if (Sha256Digests.equalSha256(sha256, "0".repeat(64))) {
            throw new IllegalArgumentException("Initial write identity must be nonzero");
        }
    }
}
