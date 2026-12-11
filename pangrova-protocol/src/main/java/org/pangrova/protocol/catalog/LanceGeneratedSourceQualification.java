package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

/** Independently verified read-only generated-source release, never supplied by a query or connector. */
@Internal
public record LanceGeneratedSourceQualification(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
        String nativeInventorySha256) {
    public LanceGeneratedSourceQualification {
        Sha256Digests.requireSha256(coordinatorArtifactSha256, "generated-source Coordinator artifact");
        Sha256Digests.requireSha256(acceptanceEvidenceSha256, "generated-source acceptance evidence");
        Sha256Digests.requireSha256(nativeInventorySha256, "generated-source Native inventory");
    }

    /** Only the original same-version Worker inventory may serve the private observation. */
    public boolean supportsInventory(CapabilityInventory actual) {
        if (actual == null || !CanonicalProtocolIdentity.current().equals(actual.getProtocol())) return false;
        CapabilityInventoryCodec.validate(actual);
        return Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()));
    }

    /** The trusted installer must match the actual running artifact, not a caller-selected property. */
    public void requireCoordinator(String actual) {
        if (!Sha256Digests.equalSha256(coordinatorArtifactSha256, actual)) {
            throw new IllegalStateException("Generated-source proof differs from the current Coordinator artifact");
        }
    }
}
