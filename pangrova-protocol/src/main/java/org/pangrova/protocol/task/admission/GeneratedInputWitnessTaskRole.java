package org.pangrova.protocol.task.admission;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.CapabilityInventory;

/** The independently enrolled Worker role for a private generated-input read. */
@Internal
public interface GeneratedInputWitnessTaskRole {
    String workerId();
    String tenant();
    String inventorySha256();
    void requireArtifact(ArtifactBinding artifact);

    /** Match the registered Worker and exact inventory before using either storage role. */
    default boolean supports(String worker, CapabilityInventory inventory) {
        return workerId().equals(worker) && inventory != null
                && CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                && Sha256Digests.matchesSha256(inventory.toByteArray(), inventorySha256());
    }
}
