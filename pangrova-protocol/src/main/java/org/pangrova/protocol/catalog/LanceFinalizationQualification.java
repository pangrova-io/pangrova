package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.util.Objects;
import java.util.Set;

/** Same-release evidence for exactly one private finalization role; never a task or credential grant. */
@Internal
public record LanceFinalizationQualification(
        LanceFinalizationRole role, String acceptanceSha256, String nativeInventorySha256, StorageType provider,
        boolean indexed) {
    public static final String COHORT = "LANCE15:S3:ORDINARY:COMPACT:FINALIZATION_V1";
    public static final String OSS_COHORT = "LANCE15:OSS:ORDINARY:COMPACT:FINALIZATION_V1";
    public static final String BTREE_S3_COHORT = "LANCE15:S3:BTREE:COMPACT:FINALIZATION_V1";

    public LanceFinalizationQualification(LanceFinalizationRole role, String acceptanceSha256,
            String nativeInventorySha256) {
        this(role, acceptanceSha256, nativeInventorySha256, StorageType.S3, false);
    }

    public LanceFinalizationQualification(LanceFinalizationRole role, String acceptanceSha256,
            String nativeInventorySha256, StorageType provider) {
        this(role, acceptanceSha256, nativeInventorySha256, provider, false);
    }

    public LanceFinalizationQualification {
        Objects.requireNonNull(provider);
        if (provider != StorageType.S3 && provider != StorageType.OSS) {
            throw new IllegalArgumentException("Lance finalization requires its versioned provider");
        }
        if (indexed && provider != StorageType.S3) {
            throw new IllegalArgumentException("BTree finalization requires independent S3 release evidence");
        }
        Objects.requireNonNull(role);
        Sha256Digests.requireSha256(acceptanceSha256, "Lance finalization release acceptance");
        Sha256Digests.requireSha256(nativeInventorySha256, "Lance finalization Native inventory");
    }

    /** Projects a provider-specific cohort for this private Native finalization lane. */
    public static LanceFinalizationQualification fromVerifiedCohorts(LanceFinalizationRole role, Set<String> cohorts,
            String acceptanceSha256, String nativeInventorySha256) {
        if (Set.of(BTREE_S3_COHORT).equals(cohorts)) {
            return new LanceFinalizationQualification(role, acceptanceSha256, nativeInventorySha256,
                    StorageType.S3, true);
        }
        return new LanceFinalizationQualification(role, acceptanceSha256, nativeInventorySha256,
                verifiedProvider(cohorts));
    }

    /** Select exactly one independently signed provider for the ordinary finalization bootstrap. */
    public static StorageType verifiedProvider(Set<String> cohorts) {
        if (Set.of(COHORT).equals(cohorts)) return StorageType.S3;
        if (Set.of(OSS_COHORT).equals(cohorts)) return StorageType.OSS;
        throw new IllegalArgumentException("The original Lance S3 finalization cohort or separate OSS is required");
    }

    /** Pin the resolved original task location to the provider independently accepted for this role. */
    public void requireStorage(String authenticatedLocation) {
        if (StorageObjectScope.requireRemoteProvider(authenticatedLocation) != provider) {
            throw new IllegalArgumentException("Lance maintenance storage differs from its original accepted cohort");
        }
    }

    /** Compare to the actual runtime inventory, not configuration or the other role's receipt. */
    public void requireInventory(CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        if (!CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()))) {
            throw new IllegalStateException("Lance finalization acceptance belongs to another Native release");
        }
    }

    /** Match the dispatched operation as well as its assigned producer or observer role. */
    public void requireOperation(LanceCompactionFinalWorkerLease lease) {
        requireRole(lease.role());
        if (indexed != (lease.indexedContributor() != null)) {
            throw new IllegalArgumentException("Lance finalization belongs to another signed operation cohort");
        }
    }

    /** Read authority cannot be substituted for the independently accepted write role, or vice versa. */
    public void requireRole(LanceFinalizationRole expected) {
        if (role != expected) throw new IllegalArgumentException("Lance finalization belongs to another release role");
    }
}
