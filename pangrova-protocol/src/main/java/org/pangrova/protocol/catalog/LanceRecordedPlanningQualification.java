package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.util.Objects;
import java.util.Set;

/** Independent same-release read-only planner evidence, never a write role or an execution grant. */
@Internal
public record LanceRecordedPlanningQualification(String acceptanceSha256, String nativeInventorySha256,
        StorageType provider) {
    public static final String COHORT = "LANCE15:S3:ORDINARY:COMPACT:RECORDED_PLANNING_V1";
    public static final String OSS_COHORT = "LANCE15:OSS:ORDINARY:COMPACT:RECORDED_PLANNING_V1";

    public LanceRecordedPlanningQualification(String acceptanceSha256, String nativeInventorySha256) {
        this(acceptanceSha256, nativeInventorySha256, StorageType.S3);
    }

    public LanceRecordedPlanningQualification {
        Objects.requireNonNull(provider);
        if (provider != StorageType.S3 && provider != StorageType.OSS) {
            throw new IllegalArgumentException("Lance recorded planning requires its versioned provider");
        }
        Sha256Digests.requireSha256(acceptanceSha256, "Lance recorded planning acceptance");
        Sha256Digests.requireSha256(nativeInventorySha256, "Lance recorded planning Native inventory");
    }

    /** Accept one independently qualified ordinary SDK provider. */
    public static LanceRecordedPlanningQualification fromVerifiedCohorts(Set<String> cohorts,
            String acceptanceSha256, String nativeInventorySha256) {
        return new LanceRecordedPlanningQualification(acceptanceSha256, nativeInventorySha256,
                verifiedProvider(cohorts));
    }

    /** Select exactly one independently signed planner provider. */
    public static StorageType verifiedProvider(Set<String> cohorts) {
        if (Set.of(COHORT).equals(cohorts)) return StorageType.S3;
        if (Set.of(OSS_COHORT).equals(cohorts)) return StorageType.OSS;
        throw new IllegalArgumentException("The original Lance S3 SDK planning cohort or separate OSS is required");
    }

    /** Pin the resolved original task location to the provider independently accepted for this role. */
    public void requireStorage(String authenticatedLocation) {
        if (StorageObjectScope.requireRemoteProvider(authenticatedLocation) != provider) {
            throw new IllegalArgumentException("Lance maintenance storage differs from its original accepted cohort");
        }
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
