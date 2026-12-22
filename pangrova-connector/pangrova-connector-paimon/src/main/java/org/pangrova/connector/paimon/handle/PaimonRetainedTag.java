package org.pangrova.connector.paimon.handle;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Exact materialization-owned SDK tag selection, never inferred from table properties. */
@Internal
public record PaimonRetainedTag(String name, long snapshotId, String sourceIdentity) {
    public PaimonRetainedTag {
        requireText(name, "retained tag name");
        if (snapshotId <= 0 || !Sha256Digests.isSha256Hex(sourceIdentity)) {
            throw new IllegalArgumentException("Retained Paimon tag requires its exact physical snapshot identity");
        }
    }
}
