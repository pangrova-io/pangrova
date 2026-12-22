package org.pangrova.protocol.stage;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

/** Separate installed FILE query role; Stage publication and Blob credentials cannot supply it. */
@Internal
public record RetainedStageFileQualification(String backendSha256, String acceptanceSha256,
        String nativeInventorySha256) {
    public RetainedStageFileQualification {
        Sha256Digests.requireSha256(backendSha256, "retained FILE backend");
        Sha256Digests.requireSha256(acceptanceSha256, "retained FILE acceptance");
        Sha256Digests.requireSha256(nativeInventorySha256, "retained FILE Worker inventory");
    }

    /** Checks the independently installed backend scope and exact Native capability inventory. */
    public void requireMatches(String backend, CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        if (!Sha256Digests.equalSha256(backendSha256, backend)
                || !CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()))) {
            throw new IllegalArgumentException("Retained FILE differs from the independently qualified Worker");
        }
    }
}
