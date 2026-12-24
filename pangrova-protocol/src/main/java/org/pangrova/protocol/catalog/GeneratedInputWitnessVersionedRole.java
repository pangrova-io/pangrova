package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.util.Objects;

/** Independently signed private remote witness role; ordinary generated reader cannot mint it. */
public record GeneratedInputWitnessVersionedRole(String workerId, String tenant, String inventorySha256,
        String acceptanceSha256, long maximumBytes, OriginalAuthority resolver)
        implements GeneratedInputWitnessTaskRole {
    @FunctionalInterface
    public interface OriginalAuthority {
        ArtifactStorageAuthority resolve(String artifactId, String generation);
    }

    public GeneratedInputWitnessVersionedRole {
        if (workerId == null || !workerId.matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
                || tenant == null || tenant.isBlank() || maximumBytes <= 0
                || maximumBytes > GeneratedInputWitnessReadContract.MAX_READ_BYTES) {
            throw new IllegalArgumentException("Versioned witness requires exact tenant, Worker and bounded bytes");
        }
        Sha256Digests.requireSha256(inventorySha256, "versioned witness inventory");
        Sha256Digests.requireSha256(acceptanceSha256, "versioned witness acceptance");
        Objects.requireNonNull(resolver);
    }

    @Override
    public boolean supports(String worker, CapabilityInventory inventory) {
        return workerId.equals(worker) && inventory != null
                && CanonicalProtocolIdentity.current().equals(inventory.getProtocol())
                && Sha256Digests.matchesSha256(inventory.toByteArray(), inventorySha256);
    }

    @Override
    public void requireArtifact(ArtifactBinding artifact) {
        if (!artifact.hasOriginalGeneratedValuesStorage()
                || !artifact.getOriginalGeneratedValuesStorage().equals(
                        resolver.resolve(artifact.getArtifactId(), artifact.getGeneration()))
                || GeneratedInputWitnessReadContract.prepare(artifact).bytes() > maximumBytes) {
            throw new IllegalArgumentException("Versioned witness differs from its original exact remote scope");
        }
    }

    public void requireRegistered(String worker, String encoded) {
        if (!supports(worker, CapabilityInventoryCodec.decode(encoded))) {
            throw new IllegalStateException("Versioned witness differs from its registered Worker inventory");
        }
    }
}
