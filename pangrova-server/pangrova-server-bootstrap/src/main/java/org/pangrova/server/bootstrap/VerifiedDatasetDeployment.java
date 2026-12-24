package org.pangrova.server.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.server.bootstrap.enums.ScalarPublicationIdentityKind;
import org.pangrova.server.bootstrap.enums.ScalarReadKind;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Strict operator-provisioned Dataset evidence shared by Coordinator and Worker startup. */
public final class VerifiedDatasetDeployment {
    public static final String KEY = "--dataset-trust-key";
    public static final String MANIFEST = "--dataset-release";
    private static final Set<TrustedReleaseRole> ROLES = Set.of(TrustedReleaseRole.DATASET_PHYSICAL_VECTOR,
            TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON, TrustedReleaseRole.DATASET_SINGLETON_TERMINAL_EXPORT,
            TrustedReleaseRole.DATASET_TERMINAL_EXPORT, TrustedReleaseRole.DATASET_COMPUTE_EXPORT,
            TrustedReleaseRole.DATASET_PUBLIC_MATERIALIZED, TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED,
            TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ,
            TrustedReleaseRole.PAIMON_V161_OSS_READ, TrustedReleaseRole.LANCE_V241_OSS_READ,
            TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ, TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY,
            TrustedReleaseRole.ICEBERG_RETAINED_EQUALITY_READ, TrustedReleaseRole.ICEBERG_RETAINED_MIXED_READ,
            TrustedReleaseRole.OSS_RETAINED_BLOB_READ, TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ,
            TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT,
            TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_READ,
            TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT,
            TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_TENSOR_READ,
            TrustedReleaseRole.OFFICIAL_INDEX_BUILD, TrustedReleaseRole.OFFICIAL_INDEX_INDEPENDENT_OBSERVE,
            TrustedReleaseRole.OFFICIAL_INDEX_SELECTED_READ,
            TrustedReleaseRole.OFFICIAL_INDEX_RETAINED_CREATE_PAIR,
            TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD,
            TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE,
            TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ);

    private VerifiedDatasetDeployment() {}

    /** Returns signed equality evidence without depending on the execution protocol. */
    public static VerifiedRole icebergEqualityEvidence(VerifiedRole proof) {
        if (proof.acceptance().role() != TrustedReleaseRole.ICEBERG_RETAINED_EQUALITY_READ) {
            throw new IllegalArgumentException("Expected retained Iceberg equality READ acceptance");
        }
        return proof;
    }

    /** Bind the independent private role to one logical Worker before resolving its pinned incarnation. */
    public static String retainedBlobWorkerId(VerifiedRole proof) {
        var acceptance = proof.acceptance();
        String prefix = "LANCE:OSS:RETAINED_BLOB_V1:";
        var cohort = acceptance.cohorts().iterator().next();
        if (acceptance.role() != TrustedReleaseRole.OSS_RETAINED_BLOB_READ
                || acceptance.cohorts().size() != 1 || !cohort.startsWith(prefix)
                || cohort.length() == prefix.length()) {
            throw new IllegalArgumentException("Expected independent retained OSS Blob read Worker cohort");
        }
        return cohort.substring(prefix.length());
    }

    /** Retained Blob Flight may not borrow the already accepted REST window. */
    public static Optional<VerifiedRole> blobFlight(Map<TrustedReleaseRole, VerifiedRole> roles) {
        var proved = roles.get(TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT);
        if (proved == null) return Optional.empty();
        var rest = roles.get(TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ);
        var singleton = roles.get(TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON);
        if (rest == null || singleton == null
                || !singleton.acceptance().cohorts().contains("LANCE")
                || !rest.acceptance().release().equals(proved.acceptance().release())
                || !singleton.acceptance().release().equals(proved.acceptance().release())
                || !rest.observedArtifacts().equals(proved.observedArtifacts())
                || !singleton.observedArtifacts().equals(proved.observedArtifacts())
                || rest.acceptance().acceptanceSha256().equals(proved.acceptance().acceptanceSha256())
                || singleton.acceptance().acceptanceSha256().equals(proved.acceptance().acceptanceSha256())) {
            throw new IllegalArgumentException(
                    "Blob Flight requires its own evidence within the exact Dataset release");
        }
        return Optional.of(proved);
    }

    /** The same signed Fleet cohort selects only this logical Worker on both deployment processes. */
    public static String blobFlightWorkerId(VerifiedRole proof) {
        if (proof.acceptance().role() != TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT) {
            throw new IllegalArgumentException("Expected independently accepted Blob Flight role");
        }
        String cohort = proof.acceptance().cohorts().iterator().next();
        return cohort.substring("LANCE:S3:RETAINED_BLOB_FLIGHT_V1:".length());
    }

    /** OSS public exposure requires independent REST/Flight evidence and cannot borrow S3 qualification. */
    public static Optional<VerifiedRole> ossPublicBlob(
            Map<TrustedReleaseRole, VerifiedRole> roles, boolean flight) {
        var role = flight ? TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT
                : TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_READ;
        var proved = roles.get(role);
        if (proved == null) return Optional.empty();
        var retained = roles.get(TrustedReleaseRole.OSS_RETAINED_BLOB_READ);
        var rest = flight ? ossPublicBlob(roles, false).orElse(null) : null;
        if (retained == null || proved.acceptance().role() != role
                || !searchWorkerId(proved).equals(retainedBlobWorkerId(retained))
                || !sameIndependentOssBlobRole(proved, retained)
                || flight && (rest == null || !sameIndependentOssBlobRole(proved, rest))) {
            throw new IllegalArgumentException("Public OSS Blob requires independent evidence on the retained Worker");
        }
        return Optional.of(proved);
    }

    private static boolean sameIndependentOssBlobRole(VerifiedRole selected, VerifiedRole baseline) {
        return selected.acceptance().release().equals(baseline.acceptance().release())
                && selected.observedArtifacts().equals(baseline.observedArtifacts())
                && !selected.acceptance().acceptanceSha256().equals(baseline.acceptance().acceptanceSha256())
                && searchWorkerId(selected).equals(searchWorkerId(baseline));
    }

    /**
     * Independently check both signed releases and the exact cohort subset.
     * This checks evidence only. The public serving route must still be installed separately.
     */
    public static Optional<VerifiedRole> ossPublicTensor(Map<TrustedReleaseRole, VerifiedRole> roles) {
        var proof = roles.get(TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_TENSOR_READ);
        if (proof == null) return Optional.empty();
        var selected = roles.get(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ);
        if (selected == null
                || selected.acceptance().role() != TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ
                || proof.acceptance().role() != TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_TENSOR_READ
                || !proof.acceptance().release().equals(selected.acceptance().release())
                || !proof.observedArtifacts().equals(selected.observedArtifacts())
                || proof.acceptance().acceptanceSha256().equals(selected.acceptance().acceptanceSha256())
                || proof.acceptance().cohorts().stream().map(cohort ->
                        cohort.replace("LANCE:OSS:TENSOR_SNAPSHOT_V1:", "LANCE:OSS:SELECTED_PARTITION_V1:"))
                        .anyMatch(cohort -> !selected.acceptance().cohorts().contains(cohort))) {
            throw new IllegalArgumentException("Public OSS tensor requires independent original selected evidence");
        }
        return Optional.of(proof);
    }

    /** Every profile in one signed search role must name the same Worker. */
    public static String searchWorkerId(VerifiedRole proof) {
        var cohorts = proof.acceptance().cohorts();
        String first = cohorts.iterator().next();
        String id = first.substring(first.lastIndexOf(':') + 1);
        if (id.isEmpty() || cohorts.stream().anyMatch(value -> !value.endsWith(":" + id))) {
            throw new IllegalArgumentException("Expected a single Worker for the signed search profiles");
        }
        return id;
    }

    /** Verify the enrolled process before passing the signed profiles to the protocol validator. */
    public static Set<String> searchProfiles(VerifiedRole proof, String workerId) {
        if (!searchWorkerId(proof).equals(workerId)) {
            throw new IllegalArgumentException("Official index role names another Worker");
        }
        return proof.acceptance().cohorts().stream().map(value -> value.substring(0, value.lastIndexOf(':')))
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    /** Original independent search deployment pair and, when verified, its additional joint capability. */
    public static final class SearchPublication {
        private final VerifiedRole producer;
        private final VerifiedRole observer;
        private final Optional<OfficialIndexJointRelease> joint;

        private SearchPublication(VerifiedRole producer, VerifiedRole observer,
                Optional<OfficialIndexJointRelease> joint) {
            if (producer.acceptance().role() != TrustedReleaseRole.OFFICIAL_INDEX_BUILD
                    || observer.acceptance().role() != TrustedReleaseRole.OFFICIAL_INDEX_INDEPENDENT_OBSERVE
                    || searchWorkerId(producer).equals(searchWorkerId(observer))
                    || !searchProfiles(producer, searchWorkerId(producer))
                            .equals(searchProfiles(observer, searchWorkerId(observer)))
                    || !producer.acceptance().release().equals(observer.acceptance().release())
                    || !producer.observedArtifacts().equals(observer.observedArtifacts())) {
                throw new IllegalArgumentException("Expected independent Workers for the same search profiles");
            }
            this.producer = producer;
            this.observer = observer;
            this.joint = joint;
        }

        public VerifiedRole producer() { return producer; }

        public VerifiedRole observer() { return observer; }

        /** The current local registered process must match this exact signed joint role. */
        public boolean matchesJointProcess(TrustedReleaseRole role, OfficialIndexJointRelease.Process current) {
            return joint.filter(proof -> proof.matchesProcess(role, current)).isPresent();
        }
    }

    /** Resolve both signed search roles atomically before any Worker is admitted. */
    public static Optional<SearchPublication> searchPublication(Map<TrustedReleaseRole, VerifiedRole> grants) {
        var pair = signedSearchPair(grants);
        var joint = OfficialIndexJointRelease.resolve(grants);
        return pair.map(value -> new SearchPublication(value.producer(), value.observer(), joint));
    }

    static Optional<SearchPublication> signedSearchPair(Map<TrustedReleaseRole, VerifiedRole> grants) {
        var build = grants.get(TrustedReleaseRole.OFFICIAL_INDEX_BUILD);
        var observe = grants.get(TrustedReleaseRole.OFFICIAL_INDEX_INDEPENDENT_OBSERVE);
        if (build == null && observe == null) return Optional.empty();
        if (build == null || observe == null) {
            throw new IllegalArgumentException("Incomplete official search publication pair");
        }
        return Optional.of(new SearchPublication(build, observe, Optional.empty()));
    }

    /** Producer and observer are separately signed, with distinct Worker IDs in the same manifest. */
    public record ScalarPublication(VerifiedRole producer, VerifiedRole observer) {
        public ScalarPublication {
            if (producer.acceptance().role() != TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD
                    || observer.acceptance().role() != TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE
                    || scalarWorkerId(producer).equals(scalarWorkerId(observer))
                    || scalarPublicationCohort(producer).provider() != scalarPublicationCohort(observer).provider()
                    || scalarPublicationCohort(producer).segments() != scalarPublicationCohort(observer).segments()
                    || scalarPublicationCohort(producer).mode() != scalarPublicationCohort(observer).mode()
                    || !producer.acceptance().release().equals(observer.acceptance().release())
                    || !producer.observedArtifacts().equals(observer.observedArtifacts())) {
                throw new IllegalArgumentException("Expected two independently qualified S3 B-tree Workers");
            }
        }

        /** Return only this process's independently signed grant. */
        public VerifiedRole forWorker(String id) {
            if (scalarWorkerId(producer).equals(id)) return producer;
            if (scalarWorkerId(observer).equals(id)) return observer;
            throw new IllegalArgumentException("Worker is absent from the signed S3 B-tree pair");
        }
    }

    /** Require a signed publication role bound to a specific logical Worker. */
    public static String scalarWorkerId(VerifiedRole proof) {
        return scalarPublicationCohort(proof).workerId();
    }

    /** SDK-assigned publication uses an explicit signed cohort, never a legacy segment-count inference. */
    public static ScalarPublicationCohort scalarPublicationCohort(VerifiedRole proof) {
        var acceptance = proof.acceptance();
        if ((acceptance.role() != TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD
                && acceptance.role() != TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE)
                || acceptance.cohorts().size() != 1) {
            throw new IllegalArgumentException("Expected an independent exact B-tree Worker cohort");
        }
        String cohort = acceptance.cohorts().iterator().next();
        String oss = "LANCE15:OSS:STABLE_ID:BTREE:";
        if (cohort.startsWith(oss) && cohort.length() > oss.length()) {
            return new ScalarPublicationCohort(cohort.substring(oss.length()), 1,
                    ScalarPublicationIdentityKind.RESERVED, StorageType.OSS);
        }
        String single = "LANCE15:S3:STABLE_ID:BTREE:";
        String dual = "LANCE15:S3:STABLE_ID:BTREE_TWO:";
        String sdkThree = "LANCE15:S3:STABLE_ID:BTREE_SDK_EXACT_THREE:";
        String residual = "LANCE15:S3:STABLE_ID:BTREE_SDK_TWO_WITH_EXACT_RESIDUAL:";
        if (cohort.startsWith(single) && cohort.length() > single.length()) {
            return new ScalarPublicationCohort(cohort.substring(single.length()), 1,
                    ScalarPublicationIdentityKind.RESERVED, StorageType.S3);
        }
        if (cohort.startsWith(dual) && cohort.length() > dual.length()) {
            return new ScalarPublicationCohort(cohort.substring(dual.length()), 2,
                    ScalarPublicationIdentityKind.RESERVED, StorageType.S3);
        }
        if (cohort.startsWith(sdkThree) && cohort.length() > sdkThree.length()) {
            return new ScalarPublicationCohort(cohort.substring(sdkThree.length()), 3,
                    ScalarPublicationIdentityKind.SDK_ASSIGNED, StorageType.S3);
        }
        if (cohort.startsWith(residual) && cohort.length() > residual.length()) {
            return new ScalarPublicationCohort(cohort.substring(residual.length()), 2,
                    ScalarPublicationIdentityKind.SDK_ASSIGNED_RESIDUAL, StorageType.S3);
        }
        throw new IllegalArgumentException("Expected an independent exact B-tree Worker cohort");
    }

    public record ScalarPublicationCohort(String workerId, int segments, ScalarPublicationIdentityKind mode,
            StorageType provider) {}

    /** Read grants are independent of both publication roles and name exactly one registered process. */
    public static String scalarReadWorkerId(VerifiedRole proof) {
        return scalarReadCohort(proof).workerId();
    }

    /** The signed read cohort chooses one named Worker and exactly one wire profile. */
    public static ScalarReadCohort scalarReadCohort(VerifiedRole proof) {
        var acceptance = proof.acceptance();
        if (acceptance.role() != TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ
                || acceptance.cohorts().size() != 1) {
            throw new IllegalArgumentException("Expected an independent exact B-tree selected-read role");
        }
        String cohort = acceptance.cohorts().iterator().next();
        String single = "LANCE15:S3:STABLE_ID:BTREE:EQUALITY:";
        String oss = "LANCE15:OSS:STABLE_ID:BTREE:EQUALITY:";
        if (cohort.startsWith(oss) && cohort.length() > oss.length()) {
            return new ScalarReadCohort(cohort.substring(oss.length()), ScalarReadKind.OSS_SINGLE);
        }
        String dual = "LANCE15:S3:STABLE_ID:BTREE:EQUALITY_TWO:";
        String triple = "LANCE15:S3:STABLE_ID:BTREE:EQUALITY_THREE:";
        String residual = "LANCE15:S3:STABLE_ID:BTREE:EQUALITY_TWO_RESIDUAL:";
        if (cohort.startsWith(single) && cohort.length() > single.length()) {
            return new ScalarReadCohort(cohort.substring(single.length()), ScalarReadKind.SINGLE);
        }
        if (cohort.startsWith(dual) && cohort.length() > dual.length()) {
            return new ScalarReadCohort(cohort.substring(dual.length()), ScalarReadKind.EXACT_TWO);
        }
        if (cohort.startsWith(triple) && cohort.length() > triple.length()) {
            return new ScalarReadCohort(cohort.substring(triple.length()), ScalarReadKind.EXACT_THREE);
        }
        if (cohort.startsWith(residual) && cohort.length() > residual.length()) {
            return new ScalarReadCohort(cohort.substring(residual.length()), ScalarReadKind.EXACT_TWO_RESIDUAL);
        }
        throw new IllegalArgumentException("Unknown exact B-tree selected-read cohort");
    }

    /** Profile and process extracted together from one independently signed cohort. */
    public record ScalarReadCohort(String workerId, ScalarReadKind kind) {}

    /** Publication requires both original roles or neither, on every participating process. */
    public static Optional<ScalarPublication> scalarPublication(Map<TrustedReleaseRole, VerifiedRole> grants) {
        var build = grants.get(TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD);
        var observe = grants.get(TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE);
        if (build == null && observe == null) return Optional.empty();
        if (build == null || observe == null) {
            throw new IllegalArgumentException("Incomplete S3 B-tree publication pair");
        }
        return Optional.of(new ScalarPublication(build, observe));
    }

    public static Path runningArtifact(Class<?> entry) throws URISyntaxException, IOException {
        return VerifiedRoleDeployment.runningArtifact(entry);
    }

    public static Optional<Path> argument(String[] args, String option) {
        return VerifiedRoleDeployment.argument(args, option);
    }

    /** Verify the signed Dataset manifest and its cross-role dependencies before startup. */
    public static Map<TrustedReleaseRole, VerifiedRole> verify(Path key, Path manifest, Path coordinator,
            Optional<Path> runningWorker) throws IOException, GeneralSecurityException {
        var roles = VerifiedRoleDeployment.verify(key, manifest, coordinator, runningWorker, ROLES);
        // Both configured processes validate the same signed cohort before installing any Dataset roles.
        if (ossPublicBlob(roles, true).isEmpty()) {
            ossPublicBlob(roles, false);
        }
        ossPublicTensor(roles);
        return roles;
    }
}
