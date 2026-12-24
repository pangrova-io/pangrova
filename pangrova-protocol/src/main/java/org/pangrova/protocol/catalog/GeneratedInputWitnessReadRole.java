package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.nio.file.Path;

/** The independently signed original local role, never a provider grant or user request. */
@Internal
public record GeneratedInputWitnessReadRole(String workerId, String tenant, Path root,
        String acceptanceSha256, String inventorySha256) implements GeneratedInputWitnessTaskRole {
    public GeneratedInputWitnessReadRole {
        if (workerId == null || !workerId.matches("[A-Za-z0-9._-]{1,128}")
                || tenant == null || tenant.isBlank() || root == null || !root.isAbsolute()
                || !root.normalize().equals(root)) {
            throw new IllegalArgumentException("Generated witness read requires its exact Worker, tenant and root");
        }
        Sha256Digests.requireSha256(acceptanceSha256, "original generated witness acceptance");
        Sha256Digests.requireSha256(inventorySha256, "original generated witness inventory");
    }

    /** The shared role proof is checked against the actual registered Worker inventory, not a client declaration. */
    public boolean supports(String worker, CapabilityInventory inventory) {
        return workerId.equals(worker) && inventory != null
                && CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                && Sha256Digests.matchesSha256(inventory.toByteArray(), inventorySha256);
    }

    @Override
    public void requireArtifact(org.pangrova.protocol.v2.ArtifactBinding artifact) {
        if (artifact.hasOriginalGeneratedValuesStorage()) {
            throw new IllegalArgumentException("Local generated witness cannot acquire a remote provider role");
        }
        GeneratedInputWitnessReadContract.prepare(artifact);
    }

    /** Reject an unregistered or different running release before installing the local read owner. */
    public void requireRegistered(String worker, String encoded) {
        if (!supports(worker, CapabilityInventoryCodec.decode(encoded))) {
            throw new IllegalStateException("Generated witness role differs from its enrolled Worker inventory");
        }
    }
}
