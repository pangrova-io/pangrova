package org.pangrova.protocol.storage;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

/** Independent release scope for frozen FILE readback, never a preparation or child-write grant. */
@Internal
public record FrozenStageReadQualification(String backendSha256, String acceptanceEvidenceSha256,
        String nativeInventorySha256) {
    public FrozenStageReadQualification {
        Sha256Digests.requireSha256(backendSha256, "frozen FILE destination scope");
        Sha256Digests.requireSha256(acceptanceEvidenceSha256, "independent frozen FILE read acceptance");
        Sha256Digests.requireSha256(nativeInventorySha256, "frozen FILE registered inventory");
    }

    /** Requires the exact installed original provider and Worker distribution. */
    public void requireMatches(String backend, CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        if (!Sha256Digests.equalSha256(backendSha256, backend)
                || !CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()))) {
            throw new IllegalArgumentException("Frozen FILE read differs from the independently accepted installation");
        }
    }
}
