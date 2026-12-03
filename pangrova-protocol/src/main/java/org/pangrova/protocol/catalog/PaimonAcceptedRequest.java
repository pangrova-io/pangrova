package org.pangrova.protocol.catalog;

import java.util.Objects;
import org.pangrova.common.crypto.Sha256Digests;

/** Immutable accepted publication and original SDK bytes. This value is not an authorization or a lookup by name. */
public record PaimonAcceptedRequest(PaimonRetainedPublication accepted, PaimonCatalogProposal original) {
    public PaimonAcceptedRequest {
        Objects.requireNonNull(accepted);
        Objects.requireNonNull(original);
        var root = accepted.root();
        if (!root.tableUuid().equals(original.tableUuid()) || !root.branch().equals(original.branch())
                || !root.scope().equals(original.scope()) || original.parentSnapshot() + 1 != accepted.snapshot()
                || !Sha256Digests.equalSha256(accepted.fingerprint(), original.fingerprint())
                || !Sha256Digests.equalSha256(accepted.requestSha256(), original.requestDigest())
                || !Sha256Digests.equalSha256(accepted.membershipSha256(), original.membershipDigest())) {
            throw new IllegalArgumentException("Paimon accepted publication does not identify the original request");
        }
    }
}
