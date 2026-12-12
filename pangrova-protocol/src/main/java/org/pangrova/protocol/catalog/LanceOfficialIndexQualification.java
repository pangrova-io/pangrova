package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.LanceBm25TokenizerProfile;
import org.pangrova.protocol.v2.LanceIvfFlatL2Spec;
import org.pangrova.protocol.v2.LanceOfficialIndexRowDomain;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
import org.pangrova.protocol.v2.LanceUtf8Bm25Spec;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/** Independent exact official index release evidence; never a source grant, credential or request. */
@Internal
public record LanceOfficialIndexQualification(LanceIndexQualificationRole role, Set<LanceOfficialIndexSpec> profiles,
        String acceptanceEvidenceSha256, String nativeInventorySha256) {
    private static final int FIXTURE_VECTOR_DIMENSIONS = 4;
    private static final int MAX_PROFILES = 2;
    private static final String VECTOR_COHORT = "LANCE15:S3:STABLE_ID:IVF_FLAT_L2:F32:4";
    private static final String TEXT_COHORT = "LANCE15:S3:STABLE_ID:UTF8_BM25:SIMPLE_ENGLISH_15";
    private static final LanceOfficialIndexSpec VECTOR = LanceOfficialIndexSpec.newBuilder()
            .setRowDomain(LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID)
            .setVector(LanceIvfFlatL2Spec.newBuilder().setDimensions(FIXTURE_VECTOR_DIMENSIONS)).build();
    private static final LanceOfficialIndexSpec TEXT = LanceOfficialIndexSpec.newBuilder()
            .setRowDomain(LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID)
            .setText(LanceUtf8Bm25Spec.newBuilder().setTokenizerProfile(
                    LanceBm25TokenizerProfile.LANCE_BM25_TOKENIZER_PROFILE_SIMPLE_ENGLISH_15)).build();

    public LanceOfficialIndexQualification {
        Objects.requireNonNull(role);
        profiles = Set.copyOf(profiles);
        if (profiles.isEmpty() || profiles.size() > MAX_PROFILES
                || profiles.stream().anyMatch(profile -> !VECTOR.equals(profile) && !TEXT.equals(profile))
                || !Sha256Digests.isSha256Hex(acceptanceEvidenceSha256)
                || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
            throw new IllegalArgumentException("Expected an independently accepted exact official index profile");
        }
    }

    /** Converts only the existing exact S3 qualification fixtures, not a general SDK dimension range. */
    public static LanceOfficialIndexQualification fromCanonicalCohorts(
            LanceIndexQualificationRole role, Set<String> cohorts,
            String acceptanceEvidenceSha256, String nativeInventorySha256) {
        var profiles = new HashSet<LanceOfficialIndexSpec>();
        for (String cohort : Set.copyOf(cohorts)) {
            var profile = switch (cohort) {
                case VECTOR_COHORT -> VECTOR;
                case TEXT_COHORT -> TEXT;
                default -> throw new IllegalArgumentException("Unknown original official index cohort");
            };
            profiles.add(profile);
        }
        return new LanceOfficialIndexQualification(role, profiles, acceptanceEvidenceSha256, nativeInventorySha256);
    }

    /** Each approved release role is independent. */
    public void requireRole(LanceIndexQualificationRole expected) {
        if (role != Objects.requireNonNull(expected)) {
            throw new IllegalArgumentException("Official index acceptance belongs to another role");
        }
    }

    /** Checks the actual registered same-version Worker capability inventory. */
    public void requireInventory(CapabilityInventory actual) {
        CapabilityInventoryCodec.validate(actual);
        if (!CanonicalProtocolIdentity.current().equals(actual.getProtocol())
                || !Sha256Digests.equalSha256(nativeInventorySha256, Sha256Digests.sha256Hex(actual.toByteArray()))) {
            throw new IllegalStateException("Official index acceptance belongs to another registered Native release");
        }
    }

    /** Exact typed profile membership, including stable row domain and dimensions or tokenizer. */
    public boolean supports(LanceOfficialIndexSpec spec) {
        return spec != null && profiles.contains(spec);
    }
}
