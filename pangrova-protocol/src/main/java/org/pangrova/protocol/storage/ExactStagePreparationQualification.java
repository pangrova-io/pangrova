package org.pangrova.protocol.storage;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

/** Independent exact FILE preparation evidence. No public FILE read, child write or Native COPY grant. */
@Internal
public record ExactStagePreparationQualification(String backendSha256, String acceptanceEvidenceSha256,
        String nativeInventorySha256) {
    public ExactStagePreparationQualification {
        Sha256Digests.requireSha256(backendSha256, "exact FILE destination scope");
        Sha256Digests.requireSha256(acceptanceEvidenceSha256, "exact FILE preparation acceptance");
        Sha256Digests.requireSha256(nativeInventorySha256, "exact FILE registered inventory");
    }

    /** The exact role remains tied to the original advertised inventory of the accepted Worker distribution. */
    public boolean matchesInventory(CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        return CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                && Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()));
    }
}
