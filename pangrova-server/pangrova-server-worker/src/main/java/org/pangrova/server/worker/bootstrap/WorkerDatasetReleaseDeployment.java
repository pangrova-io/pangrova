package org.pangrova.server.worker.bootstrap;

import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedDatasetDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** The standalone Worker installs independently qualified Dataset roles. */
final class WorkerDatasetReleaseDeployment {
    private static final String COORDINATOR = "--dataset-coordinator-artifact";
    private static final String AWAIT = "--dataset-await-signed-release";
    private static final String AWAIT_ICEBERG_MIXED = AWAIT + "=ICEBERG_RETAINED_MIXED_READ";
    private static final java.time.Duration STARTUP_WAIT = java.time.Duration.ofMinutes(2);

    private WorkerDatasetReleaseDeployment() {}

    record Roles(Optional<VerifiedRole> lanceSelected, Optional<VerifiedRole> paimonLogical,
            Optional<VerifiedRole> retainedBlob, Optional<VerifiedDatasetDeployment.ScalarPublication> scalar,
            Optional<VerifiedRole> scalarRead,
            Optional<VerifiedDatasetDeployment.SearchPublication> search, Optional<VerifiedRole> searchRead,
            Optional<VerifiedRole> paimonSnapshotHistory, Optional<VerifiedRole> icebergEqualityRead,
            Optional<VerifiedRole> icebergMixedRead, Optional<VerifiedRole> externalPaimonRead,
            Optional<VerifiedRole> externalLanceRead,
            Optional<VerifiedRole> publicBlobFlight,
            Optional<VerifiedRole> publicOssBlobFlight,
            Optional<VerifiedRole> publicOssTensor, Optional<VerifiedRole> typedMaterialized) {
        Roles {
            java.util.Objects.requireNonNull(paimonSnapshotHistory);
            java.util.Objects.requireNonNull(icebergEqualityRead);
            java.util.Objects.requireNonNull(icebergMixedRead);
            java.util.Objects.requireNonNull(externalPaimonRead);
            java.util.Objects.requireNonNull(externalLanceRead);
            java.util.Objects.requireNonNull(publicBlobFlight);
            java.util.Objects.requireNonNull(publicOssBlobFlight);
            java.util.Objects.requireNonNull(publicOssTensor);
            java.util.Objects.requireNonNull(typedMaterialized);
            scalarRead.ifPresent(VerifiedDatasetDeployment::scalarReadWorkerId);
        }

        Roles(Optional<VerifiedRole> lanceSelected, Optional<VerifiedRole> paimonLogical,
                Optional<VerifiedRole> retainedBlob, Optional<VerifiedDatasetDeployment.ScalarPublication> scalar,
                Optional<VerifiedRole> scalarRead, Optional<VerifiedDatasetDeployment.SearchPublication> search,
                Optional<VerifiedRole> searchRead, Optional<VerifiedRole> paimonSnapshotHistory,
                Optional<VerifiedRole> icebergEqualityRead, Optional<VerifiedRole> icebergMixedRead,
                Optional<VerifiedRole> externalPaimonRead, Optional<VerifiedRole> externalLanceRead,
                Optional<VerifiedRole> publicBlobFlight, Optional<VerifiedRole> publicOssBlobFlight,
                Optional<VerifiedRole> publicOssTensor) {
            this(lanceSelected, paimonLogical, retainedBlob, scalar, scalarRead, search, searchRead,
                    paimonSnapshotHistory, icebergEqualityRead, icebergMixedRead, externalPaimonRead,
                    externalLanceRead, publicBlobFlight, publicOssBlobFlight, publicOssTensor, Optional.empty());
        }

        Roles(Optional<VerifiedRole> lanceSelected, Optional<VerifiedRole> paimonLogical,
                Optional<VerifiedRole> retainedBlob, Optional<VerifiedDatasetDeployment.ScalarPublication> scalar,
                Optional<VerifiedRole> scalarRead, Optional<VerifiedDatasetDeployment.SearchPublication> search,
                Optional<VerifiedRole> searchRead, Optional<VerifiedRole> paimonSnapshotHistory,
                Optional<VerifiedRole> icebergEqualityRead, Optional<VerifiedRole> icebergMixedRead,
                Optional<VerifiedRole> externalPaimonRead, Optional<VerifiedRole> externalLanceRead,
                Optional<VerifiedRole> publicBlobFlight, Optional<VerifiedRole> publicOssBlobFlight) {
            this(lanceSelected, paimonLogical, retainedBlob, scalar, scalarRead, search, searchRead,
                    paimonSnapshotHistory, icebergEqualityRead, icebergMixedRead, externalPaimonRead,
                    externalLanceRead, publicBlobFlight, publicOssBlobFlight, Optional.empty());
        }

        Roles(Optional<VerifiedRole> lanceSelected, Optional<VerifiedRole> paimonLogical,
                Optional<VerifiedRole> retainedBlob, Optional<VerifiedDatasetDeployment.ScalarPublication> scalar,
                Optional<VerifiedRole> scalarRead, Optional<VerifiedDatasetDeployment.SearchPublication> search,
                Optional<VerifiedRole> searchRead, Optional<VerifiedRole> paimonSnapshotHistory,
                Optional<VerifiedRole> icebergEqualityRead, Optional<VerifiedRole> icebergMixedRead,
                Optional<VerifiedRole> publicBlobFlight, Optional<VerifiedRole> publicOssBlobFlight) {
            this(lanceSelected, paimonLogical, retainedBlob, scalar, scalarRead, search, searchRead,
                    paimonSnapshotHistory, icebergEqualityRead, icebergMixedRead, Optional.empty(),
                    Optional.empty(), publicBlobFlight, publicOssBlobFlight, Optional.empty());
        }

        Roles(Optional<VerifiedRole> lanceSelected, Optional<VerifiedRole> paimonLogical,
                Optional<VerifiedRole> retainedBlob, Optional<VerifiedDatasetDeployment.ScalarPublication> scalar,
                Optional<VerifiedRole> scalarRead, Optional<VerifiedDatasetDeployment.SearchPublication> search,
                Optional<VerifiedRole> searchRead) {
            this(lanceSelected, paimonLogical, retainedBlob, scalar, scalarRead, search, searchRead,
                    Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.empty(), Optional.empty(), Optional.empty());
        }

        Optional<org.pangrova.worker.catalog.TypedOssTargetRole> typedOssTargetEnrollment(String workerId) {
            return typedMaterialized.flatMap(role -> {
                String suffix = ":S3:OSS:INDEPENDENT_TARGET_V2:" + workerId;
                var providers = role.acceptance().cohorts().stream().filter(cohort -> cohort.endsWith(suffix))
                        .map(cohort -> cohort.substring(0, cohort.length() - suffix.length())
                                .toLowerCase(java.util.Locale.ROOT)).collect(java.util.stream.Collectors.toSet());
                boolean ossSource = role.acceptance().cohorts().contains(
                        "ICEBERG:OSS:S3:INDEPENDENT_TARGET_V2:" + workerId);
                return providers.isEmpty() && !ossSource ? Optional.empty() : Optional.of(
                        new org.pangrova.worker.catalog.TypedOssTargetRole(workerId,
                                role.observedArtifacts().inventorySha256(), providers, ossSource));
            });
        }

        Optional<org.pangrova.protocol.catalog.LanceOssTensorReadQualification> tensorEnrollment() {
            return publicOssTensor.map(proof -> new org.pangrova.protocol.catalog.LanceOssTensorReadQualification(
                    proof.acceptance().cohorts(), proof.acceptance().acceptanceSha256(),
                    proof.observedArtifacts().inventorySha256(),
                    PangrovaWorkerMain.lanceOssSelectedPartitionProof(lanceSelected.orElseThrow())));
        }

        Optional<org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.Enrollment>
                blobFlightEnrollment(String workerId) {
            var s3 = publicBlobFlight.filter(role ->
                    workerId.equals(VerifiedDatasetDeployment.blobFlightWorkerId(role)));
            var oss = publicOssBlobFlight.filter(role ->
                    workerId.equals(VerifiedDatasetDeployment.searchWorkerId(role)));
            if (s3.isPresent() && oss.isPresent()
                    && (!s3.get().acceptance().release().equals(oss.get().acceptance().release())
                    || !s3.get().observedArtifacts().equals(oss.get().observedArtifacts()))) {
                throw new IllegalArgumentException("Blob Flight grants differ on the enrolled Worker artifacts");
            }
            return s3.or(() -> oss).map(role ->
                    new org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.Enrollment(workerId,
                            role.observedArtifacts().inventorySha256(),
                            s3.map(proof -> proof.acceptance().acceptanceSha256()),
                            oss.map(proof -> proof.acceptance().acceptanceSha256())));
        }

        TrustedOfficialIndexWorkerRelease indexRoles(String workerId) {
            return new TrustedOfficialIndexWorkerRelease(
                    search.map(VerifiedDatasetDeployment.SearchPublication::producer)
                            .filter(role -> VerifiedDatasetDeployment.searchWorkerId(role).equals(workerId)),
                    search.map(VerifiedDatasetDeployment.SearchPublication::observer)
                            .filter(role -> VerifiedDatasetDeployment.searchWorkerId(role).equals(workerId)),
                    searchRead.filter(role -> VerifiedDatasetDeployment.searchWorkerId(role).equals(workerId)),
                    scalar.map(pair -> pair.forWorker(workerId)),
                    scalarRead.filter(proof -> VerifiedDatasetDeployment.scalarReadWorkerId(proof).equals(workerId)));
        }
    }

    /** An opt-in phased startup uses the same verifier and never starts a Worker before verification. */
    static Roles loadForStartup(String[] args, Runnable prepareOriginalIdentity)
            throws IOException, InterruptedException, GeneralSecurityException, URISyntaxException {
        var stagedRole = stagedRole(args);
        if (stagedRole.isEmpty()) {
            var verified = load(args);
            if (verified.lanceSelected().isPresent() || verified.externalLanceRead().isPresent()) {
                throw new IOException("Selected OSS Dataset startup requires a freshly signed incarnation release");
            }
            return verified;
        }
        Path trust = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.KEY).orElseThrow();
        Path manifest = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.MANIFEST).orElseThrow();
        VerifiedDatasetDeployment.argument(args, COORDINATOR).orElseThrow();
        var home = requireProtectedInputDirectory(trust, manifest);
        if (java.nio.file.Files.exists(manifest, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Phased Dataset startup requires a new release manifest for this incarnation");
        }
        byte[] anchor = java.nio.file.Files.readAllBytes(trust);
        prepareOriginalIdentity.run();
        awaitManifest(manifest, home, STARTUP_WAIT);
        requireProtectedInputDirectory(trust, manifest);
        requireUnchangedAnchor(trust, anchor);
        // The exact same accepted public key, artifacts and format validation as ordinary startup.
        var verified = load(args);
        requireUnchangedAnchor(trust, anchor);
        requireStagedRole(verified, stagedRole.orElseThrow());
        return verified;
    }

    static Optional<TrustedReleaseRole> stagedRole(String[] args) {
        var flags = java.util.Arrays.stream(args).filter(arg -> arg.equals(AWAIT) || arg.startsWith(AWAIT + "="))
                .toList();
        if (flags.size() > 1) throw new IllegalArgumentException("Signed Dataset startup wait is a single flag");
        if (flags.isEmpty()) return Optional.empty();
        return Optional.of(switch (flags.get(0)) {
            case AWAIT -> TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ;
            case AWAIT + "=LANCE_V241_OSS_READ" -> TrustedReleaseRole.LANCE_V241_OSS_READ;
            case AWAIT + "=PAIMON_V161_OSS_READ" -> TrustedReleaseRole.PAIMON_V161_OSS_READ;
            case AWAIT_ICEBERG_MIXED -> TrustedReleaseRole.ICEBERG_RETAINED_MIXED_READ;
            default -> throw new IllegalArgumentException("Unknown phased Dataset release role");
        });
    }

    static void requireStagedRole(Roles verified, TrustedReleaseRole required) throws IOException {
        switch (required) {
            case LANCE_OSS_SELECTED_PARTITION_READ -> {
                if (verified.lanceSelected().isEmpty()) {
                    throw new IOException("Phased Dataset startup lacks the signed selected OSS role");
                }
            }
            case LANCE_V241_OSS_READ -> {
                if (verified.externalLanceRead().isEmpty()) {
                    throw new IOException("Phased startup lacks the signed external Lance read");
                }
            }
            case PAIMON_V161_OSS_READ -> {
                if (verified.externalPaimonRead().isEmpty()) {
                    throw new IOException("Phased startup lacks the signed external Paimon read");
                }
            }
            case ICEBERG_RETAINED_MIXED_READ -> {
                if (verified.icebergMixedRead().isEmpty()) {
                    throw new IOException("Phased Dataset startup lacks the signed Iceberg mixed READ role");
                }
            }
            default -> throw new IllegalArgumentException("Unknown phased Dataset release role");
        }
    }

    private static void requireUnchangedAnchor(Path trust, byte[] expected) throws IOException {
        if (!java.security.MessageDigest.isEqual(expected, java.nio.file.Files.readAllBytes(trust))) {
            throw new IOException("Dataset trust anchor changed while preparing the current Worker");
        }
    }

    static Path requireProtectedInputDirectory(Path trust, Path manifest) throws IOException {
        Path parent = manifest.getParent();
        if (parent == null || !parent.equals(trust.getParent()) || !parent.toRealPath().equals(parent)) {
            throw new IOException("Phased Dataset trust key and release need one local protected directory");
        }
        requireNonWritableByOthers(parent);
        if (!java.nio.file.Files.isRegularFile(trust, java.nio.file.LinkOption.NOFOLLOW_LINKS)
                || !java.nio.file.Files.getOwner(parent).equals(java.nio.file.Files.getOwner(trust))) {
            throw new IOException("Phased Dataset trust key must be an owner-controlled local file");
        }
        requireNonWritableByOthers(trust);
        return parent;
    }

    static void awaitManifest(Path manifest, Path home, java.time.Duration wait)
            throws IOException, InterruptedException {
        long start = System.nanoTime();
        long budget = wait.toNanos();
        try (var watcher = home.getFileSystem().newWatchService()) {
            home.register(watcher, java.nio.file.StandardWatchEventKinds.ENTRY_CREATE);
            do {
                var opts = java.nio.file.LinkOption.NOFOLLOW_LINKS;
                if (java.nio.file.Files.exists(manifest, opts)) {
                    if (!java.nio.file.Files.isRegularFile(manifest, opts)
                            || !java.nio.file.Files.getOwner(home).equals(java.nio.file.Files.getOwner(manifest))) {
                        throw new IOException("Waiting Worker refused a non-owner-controlled Dataset release");
                    }
                    requireNonWritableByOthers(manifest);
                    return;
                }
                long remaining = budget - (System.nanoTime() - start);
                if (remaining <= 0) break;
                var key = watcher.poll(remaining, java.util.concurrent.TimeUnit.NANOSECONDS);
                if (key == null) break;
                key.pollEvents();
                if (!key.reset()) {
                    throw new IOException("Dataset release directory is no longer watchable");
                }
            } while (System.nanoTime() - start < budget);
        }
        throw new IOException("Timed out waiting for the independently signed Dataset release");
    }

    private static void requireNonWritableByOthers(Path path) throws IOException {
        var mode = java.nio.file.Files.getPosixFilePermissions(path, java.nio.file.LinkOption.NOFOLLOW_LINKS);
        if (mode.contains(java.nio.file.attribute.PosixFilePermission.GROUP_WRITE)
                || mode.contains(java.nio.file.attribute.PosixFilePermission.OTHERS_WRITE)) {
            throw new IOException("Phased Dataset role files must not be writable by group or other users");
        }
    }

    static Roles load(String[] args) throws IOException, GeneralSecurityException, URISyntaxException {
        var trust = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.KEY);
        var manifest = VerifiedDatasetDeployment.argument(args, VerifiedDatasetDeployment.MANIFEST);
        var coordinator = VerifiedDatasetDeployment.argument(args, COORDINATOR);
        if (trust.isEmpty() && manifest.isEmpty() && coordinator.isEmpty()) {
            return new Roles(Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.empty(), Optional.empty(), Optional.empty());
        }
        if (trust.isEmpty() || manifest.isEmpty() || coordinator.isEmpty()) {
            throw new IllegalArgumentException(
                    "Dataset roles require a public key, manifest and Coordinator artifact");
        }
        return verify(trust.orElseThrow(), manifest.orElseThrow(), coordinator.orElseThrow(),
                VerifiedDatasetDeployment.runningArtifact(PangrovaWorkerMain.class));
    }

    static Roles verify(Path key, Path manifest, Path coordinator, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var roles = VerifiedDatasetDeployment.verify(key, manifest, coordinator, Optional.of(runningWorker));
        return new Roles(Optional.ofNullable(roles.get(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.OSS_RETAINED_BLOB_READ)),
                VerifiedDatasetDeployment.scalarPublication(roles),
                Optional.ofNullable(roles.get(TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ)),
                VerifiedDatasetDeployment.searchPublication(roles),
                Optional.ofNullable(roles.get(TrustedReleaseRole.OFFICIAL_INDEX_SELECTED_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.ICEBERG_RETAINED_EQUALITY_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.ICEBERG_RETAINED_MIXED_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.PAIMON_V161_OSS_READ)),
                Optional.ofNullable(roles.get(TrustedReleaseRole.LANCE_V241_OSS_READ)),
                VerifiedDatasetDeployment.blobFlight(roles), VerifiedDatasetDeployment.ossPublicBlob(roles, true),
                VerifiedDatasetDeployment.ossPublicTensor(roles),
                Optional.ofNullable(roles.get(TrustedReleaseRole.DATASET_PUBLIC_TYPED_MATERIALIZED)));
    }
}
