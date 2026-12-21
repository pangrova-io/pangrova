package org.pangrova.connector.paimon;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

import java.util.HexFormat;

/** Stable incarnation evidence from the original accepted table root, never an SDK-synthesized UUID. */
final class PaimonRetainedPhysicalOwners {
    private PaimonRetainedPhysicalOwners() {}

    static PhysicalSourceOwner owner(PaimonRetainedPublication.Root root) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "paimon-accepted-physical-owner-v1");
        Sha256Digests.updateUtf8Frame(digest, root.deployment().catalog());
        Sha256Digests.updateUtf8Frame(digest, root.deployment().incarnation());
        Sha256Digests.updateUtf8Frame(digest, Long.toString(root.deployment().revision()));
        Sha256Digests.updateUtf8Frame(digest, root.tenant());
        Sha256Digests.updateUtf8Frame(digest, root.tableUuid().toString());
        Sha256Digests.updateUtf8Frame(digest, root.branch());
        Sha256Digests.updateUtf8Frame(digest, root.scope().namespaceId());
        Sha256Digests.updateUtf8Frame(digest, root.scope().tableRoot());
        return new PhysicalSourceOwner(HexFormat.of().formatHex(digest.digest()));
    }
}
