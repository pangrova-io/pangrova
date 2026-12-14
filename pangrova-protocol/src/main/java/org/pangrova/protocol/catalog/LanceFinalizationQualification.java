package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.util.Objects;
import java.util.Set;

/** Same-release evidence for exactly one private S3 finalization role; never a task or credential grant. */
@Internal
public record LanceFinalizationQualification(
        LanceFinalizationRole role, String acceptanceSha256, String nativeInventorySha256) {
    public static final String COHORT = "LANCE15:S3:ORDINARY:COMPACT:FINALIZATION_V1";

    public LanceFinalizationQualification {
        Objects.requireNonNull(role);
        Sha256Digests.requireSha256(acceptanceSha256, "Lance finalization release acceptance");
        Sha256Digests.requireSha256(nativeInventorySha256, "Lance finalization Native inventory");
    }

    /** Projects the only cohort implemented by this private Native finalization lane. */
    public static LanceFinalizationQualification fromVerifiedCohorts(LanceFinalizationRole role, Set<String> cohorts,
            String acceptanceSha256, String nativeInventorySha256) {
        if (!Set.of(COHORT).equals(cohorts)) {
            throw new IllegalArgumentException("The original Lance S3 finalization cohort is required");
        }
        return new LanceFinalizationQualification(role, acceptanceSha256, nativeInventorySha256);
    }

    /** Compare to the actual runtime inventory, not configuration or the other role's receipt. */
    public void requireInventory(CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        if (!CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()))) {
            throw new IllegalStateException("Lance finalization acceptance belongs to another Native release");
        }
    }

    /** Read authority cannot be substituted for the independently accepted write role, or vice versa. */
    public void requireRole(LanceFinalizationRole expected) {
        if (role != expected) throw new IllegalArgumentException("Lance finalization belongs to another release role");
    }
}
