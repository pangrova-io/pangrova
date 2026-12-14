package org.pangrova.server.bootstrap;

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
            TrustedReleaseRole.DATASET_TERMINAL_EXPORT, TrustedReleaseRole.DATASET_COMPUTE_EXPORT,
            TrustedReleaseRole.DATASET_PUBLIC_MATERIALIZED, TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ,
            TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ, TrustedReleaseRole.OSS_RETAINED_BLOB_READ,
            TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD,
            TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE,
            TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ);

    private VerifiedDatasetDeployment() {}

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

    /** Producer and observer are separately signed, with distinct Worker IDs in the same manifest. */
    public record ScalarPublication(VerifiedRole producer, VerifiedRole observer) {
        public ScalarPublication {
            if (producer.acceptance().role() != TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD
                    || observer.acceptance().role() != TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE
                    || scalarWorkerId(producer).equals(scalarWorkerId(observer))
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
        var acceptance = proof.acceptance();
        String prefix = "LANCE15:S3:STABLE_ID:BTREE:";
        String cohort = acceptance.cohorts().iterator().next();
        if ((acceptance.role() != TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD
                && acceptance.role() != TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE)
                || acceptance.cohorts().size() != 1 || !cohort.startsWith(prefix)
                || cohort.length() == prefix.length()) {
            throw new IllegalArgumentException("Expected an independent exact S3 B-tree Worker cohort");
        }
        return cohort.substring(prefix.length());
    }

    /** Read grants are independent of both publication roles and name exactly one registered process. */
    public static String scalarReadWorkerId(VerifiedRole proof) {
        var acceptance = proof.acceptance();
        String prefix = "LANCE15:S3:STABLE_ID:BTREE:EQUALITY:";
        String cohort = acceptance.cohorts().iterator().next();
        if (acceptance.role() != TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ
                || acceptance.cohorts().size() != 1 || !cohort.startsWith(prefix)
                || cohort.length() == prefix.length()) {
            throw new IllegalArgumentException("Expected an independent exact S3 B-tree selected-read role");
        }
        return cohort.substring(prefix.length());
    }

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

    public static Map<TrustedReleaseRole, VerifiedRole> verify(Path key, Path manifest, Path coordinator,
            Optional<Path> runningWorker) throws IOException, GeneralSecurityException {
        return VerifiedRoleDeployment.verify(key, manifest, coordinator, runningWorker, ROLES);
    }
}
