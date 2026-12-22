package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

/** Independent original readonly Blob release evidence, not a read request, credential or permission. */
@Internal
public record LanceOssBlobReadQualification(String acceptanceEvidenceSha256, String nativeInventorySha256) {
    public LanceOssBlobReadQualification {
        Sha256Digests.requireSha256(acceptanceEvidenceSha256, "original OSS Blob read acceptance evidence");
        Sha256Digests.requireSha256(nativeInventorySha256, "original OSS Blob Native inventory");
    }

    /** Verify the actual same-version immutable Native inventory supplied by the release owner. */
    public void requireInventory(CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        if (!CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()))) {
            throw new IllegalStateException("Original OSS Blob read belongs to another Native release");
        }
    }
}
