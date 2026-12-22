package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;

/** Exact independent provider-specific B-tree equality read evidence, not a source grant or a publication role. */
@Internal
public record LanceScalarIndexReadQualification(String acceptanceEvidenceSha256, String nativeInventorySha256,
        NativeScalarIndexReadProfile profile) {
    public static final String COHORT = "LANCE15:S3:STABLE_ID:BTREE:EQUALITY";
    public static final String OSS_COHORT = "LANCE15:OSS:STABLE_ID:BTREE:EQUALITY";
    public static final String TWO_CONTRIBUTOR_COHORT = "LANCE15:S3:STABLE_ID:BTREE:EQUALITY_TWO";
    public static final String THREE_CONTRIBUTOR_COHORT = "LANCE15:S3:STABLE_ID:BTREE:EQUALITY_THREE";
    public static final String EXACT_RESIDUAL_COHORT = "LANCE15:S3:STABLE_ID:BTREE:EQUALITY_TWO_RESIDUAL";

    public LanceScalarIndexReadQualification(String acceptanceEvidenceSha256, String nativeInventorySha256) {
        this(acceptanceEvidenceSha256, nativeInventorySha256, NativeScalarIndexReadProfile.SINGLE);
    }

    public LanceScalarIndexReadQualification {
        java.util.Objects.requireNonNull(profile, "Original scalar read profile");
        if (!Sha256Digests.isSha256Hex(acceptanceEvidenceSha256)
                || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
            throw new IllegalArgumentException("Expected accepted original B-tree equality evidence");
        }
    }

    /** Binds both scalar planner and execution to the observed current registered Native inventory. */
    public void requireInventory(CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        if (!CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()))) {
            throw new IllegalStateException("Scalar read acceptance belongs to another registered Native release");
        }
    }
}
