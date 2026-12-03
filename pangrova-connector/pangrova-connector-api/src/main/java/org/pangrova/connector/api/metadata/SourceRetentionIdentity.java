package org.pangrova.connector.api.metadata;

import java.util.HexFormat;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

/** Exact immutable accepted-publication identity; scope and owner are supplied by the catalog transaction. */
@Experimental
public record SourceRetentionIdentity(long version, String membershipId, String manifestSha256, String schemaSha256) {
    public SourceRetentionIdentity {
        if (version <= 0 || !Sha256Digests.isSha256Hex(membershipId)
                || !Sha256Digests.isSha256Hex(manifestSha256) || !Sha256Digests.isSha256Hex(schemaSha256)) {
            throw new IllegalArgumentException("Incomplete exact source retention identity");
        }
    }

    /** Creates the immutable identity without retaining a mutable digest array. */
    public static SourceRetentionIdentity from(AcceptedSourceSnapshot accepted) {
        return new SourceRetentionIdentity(accepted.version(), accepted.membershipId(),
                HexFormat.of().formatHex(accepted.manifestSha256()), HexFormat.of().formatHex(accepted.schemaSha256()));
    }
}
