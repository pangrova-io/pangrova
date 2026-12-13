package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.util.Set;

/** Independent same-release read-only planner evidence, never a write role or an execution grant. */
@Internal
public record LanceRecordedPlanningQualification(String acceptanceSha256, String nativeInventorySha256) {
    public static final String COHORT = "LANCE15:S3:ORDINARY:COMPACT:RECORDED_PLANNING_V1";

    public LanceRecordedPlanningQualification {
        Sha256Digests.requireSha256(acceptanceSha256, "Lance recorded planning acceptance");
        Sha256Digests.requireSha256(nativeInventorySha256, "Lance recorded planning Native inventory");
    }

    /** Accept only the independently qualified ordinary S3 SDK cohort. */
    public static LanceRecordedPlanningQualification fromVerifiedCohorts(Set<String> cohorts,
            String acceptanceSha256, String nativeInventorySha256) {
        if (!Set.of(COHORT).equals(cohorts)) {
            throw new IllegalArgumentException("The original Lance S3 SDK planning cohort is required");
        }
        return new LanceRecordedPlanningQualification(acceptanceSha256, nativeInventorySha256);
    }

    /** Match the actual immutable deployed Native inventory, not the publisher's installed capabilities. */
    public void requireInventory(CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        if (!CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()))) {
            throw new IllegalStateException("Lance recorded planner belongs to a different Native release");
        }
    }
}
