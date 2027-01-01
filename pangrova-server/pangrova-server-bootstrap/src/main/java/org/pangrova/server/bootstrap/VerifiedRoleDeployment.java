package org.pangrova.server.bootstrap;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.Acceptance;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.Observation;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.Release;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Strict operator-provisioned role evidence shared by Coordinator and Worker startup. */
public final class VerifiedRoleDeployment {
    private static final int MAX_BYTES = 128 * 1024;
    private static final int MAX_ROLES = 13;

    private VerifiedRoleDeployment() {}

    private record Proof(Acceptance acceptance, String signature, String report) {}

    private record Deployment(int version, Release release, String workerArtifact, String nativeLibrary,
            String registeredWorkerInventory, List<Proof> proofs) {}

    /** Co-locates proof identity with the artifact the role is actually executing. */
    public static Path runningArtifact(Class<?> entry) throws URISyntaxException, IOException {
        var source = entry.getProtectionDomain().getCodeSource();
        if (source == null) throw new IOException("Missing running role deployment artifact");
        return Path.of(source.getLocation().toURI());
    }

    /** Read one explicit absolute path without accepting duplicate options or inline values. */
    public static Optional<Path> argument(String[] args, String option) {
        Path value = null;
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith(option + "=")) {
                throw new IllegalArgumentException("Role deployment options require separate path arguments");
            }
            if (!option.equals(args[i])) continue;
            if (value != null || i + 1 == args.length) {
                throw new IllegalArgumentException("Missing or repeated role deployment option");
            }
            value = absolute(args[++i]);
        }
        return Optional.ofNullable(value);
    }

    /** Verify all supplied roles while the caller selects which of them its launcher may install. */
    static Map<TrustedReleaseRole, VerifiedRole> verify(Path key, Path manifest, Path coordinator,
            Optional<Path> runningWorker, java.util.Set<TrustedReleaseRole> allowed)
            throws IOException, GeneralSecurityException {
        return verify(trustedKey(key), read(manifest), coordinator, runningWorker, allowed);
    }

    private static PublicKey trustedKey(Path key) throws IOException, GeneralSecurityException {
        return KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(read(key)));
    }

    private static Map<TrustedReleaseRole, VerifiedRole> verify(PublicKey trusted, byte[] manifest, Path coordinator,
            Optional<Path> runningWorker, java.util.Set<TrustedReleaseRole> allowed)
            throws IOException, GeneralSecurityException {
        var deployment = JsonMapperFactory.create().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .readValue(manifest, Deployment.class);
        if (deployment.version() != 1 || deployment.proofs().isEmpty()
                || deployment.proofs().size() > Math.min(MAX_ROLES, allowed.size())) {
            throw new IllegalArgumentException("Invalid role deployment version or proof count");
        }
        Path declaredWorker = absolute(deployment.workerArtifact());
        Path worker = runningWorker.orElse(declaredWorker);
        if (runningWorker.isPresent() && !Files.isSameFile(worker, declaredWorker)) {
            throw new GeneralSecurityException("Deployment Worker differs from the running artifact");
        }
        var roles = new EnumMap<TrustedReleaseRole, VerifiedRole>(TrustedReleaseRole.class);
        for (var proof : deployment.proofs()) {
            var role = proof.acceptance().role();
            if (!allowed.contains(role) || roles.containsKey(role)) {
                throw new IllegalArgumentException("Unexpected or repeated deployment role");
            }
            var observed = new Observation(deployment.release(), coordinator, worker,
                    absolute(deployment.nativeLibrary()), absolute(deployment.registeredWorkerInventory()),
                    absolute(proof.report()));
            roles.put(role, TrustedReleaseEvidence.verify(trusted, proof.acceptance(),
                    Base64.getDecoder().decode(proof.signature()), observed));
        }
        return Map.copyOf(roles);
    }

    /** Verify only the original independently signed external metadata roles for this Coordinator. */
    public static Map<TrustedReleaseRole, VerifiedRole> verifiedExternalTableMetadata(
            Path key, Path manifest, Path coordinator) throws IOException, GeneralSecurityException {
        return verify(key, manifest, coordinator, Optional.empty(), Set.of(
                TrustedReleaseRole.ICEBERG_EXTERNAL_METADATA, TrustedReleaseRole.ICEBERG_OSS_EXTERNAL_METADATA,
                TrustedReleaseRole.PAIMON_EXTERNAL_METADATA, TrustedReleaseRole.PAIMON_OSS_EXTERNAL_METADATA));
    }

    /** Verifies an independent V161 OSS planning role on the running Coordinator artifact. */
    public static VerifiedRole verifiedExternalIcebergReadPlanning(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.ICEBERG_V161_OSS_READ_PLANNING;
        var proof = verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
        if (proof == null) throw new GeneralSecurityException("Missing independent V161 OSS planning evidence");
        return proof;
    }

    /** Verifies the independent original unissued compute role; never accepts result-only evidence. */
    public static VerifiedRole verifiedOriginalAdaptiveContinuation(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.REMOTE_ORIGINAL_ADAPTIVE_CONTINUATION;
        var proof = verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
        if (proof == null) {
            throw new GeneralSecurityException("Missing independent original unissued compute acceptance");
        }
        return proof;
    }

    /** Verifies only the separate original result continuation role on the running Coordinator. */
    public static VerifiedRole verifiedOriginalResultContinuation(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.REMOTE_ORIGINAL_RESULT_CONTINUATION;
        return verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
    }

    /** Verify the independently signed replacement role against the actual Coordinator and Native artifacts. */
    public static VerifiedRole verifiedLanceOssOverwrite(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.LANCE_OSS_ORDINARY_OVERWRITE;
        return verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
    }

    /** Verify a dedicated OSS stable-row proof without admitting a general replacement or read deployment. */
    public static VerifiedRole verifiedLanceOssStableMutation(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.LANCE_OSS_STABLE_ROW_MUTATION;
        return verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
    }

    /** The Worker verifies its own binary before admitting a signed stable target scan. */
    public static VerifiedRole verifiedLanceOssStableMutationWorker(Path key, Path manifest, Path coordinator,
            Path worker) throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.LANCE_OSS_STABLE_ROW_MUTATION;
        return verify(key, manifest, coordinator, Optional.of(worker), Set.of(role)).get(role);
    }

    /** Verifies one retained FILE query proof against the live Worker/Coordinator artifacts. */
    public static VerifiedRole verifiedRetainedStageFile(Path key, Path manifest, Path coordinator,
            Optional<Path> runningWorker) throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.FILE_RETAINED_STAGE_QUERY_READ;
        return verify(key, manifest, coordinator, runningWorker, Set.of(role)).get(role);
    }

    /** Verifies the independent, scope-bound Stage retirement qualification for an explicit Coordinator host. */
    public static VerifiedRole verifiedDisplacedStageRetirement(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.FILE_STAGE_DISPLACED_RETIREMENT;
        return verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
    }

    /** Verify the separate metadata-only external Lance OSS DDL against the live Coordinator. */
    public static VerifiedRole verifiedExternalLanceOss(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.LANCE_OSS_EXTERNAL_REGISTRATION;
        return verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
    }

    /** Verify one independent Native index retirement proof against the running Coordinator artifact. */
    public static VerifiedRole verifiedNativeIndexRetirement(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.NATIVE_INDEX_EXACT_RETIREMENT;
        return verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
    }

    /** Optional original generated source acceptance, verified against real packaged artifacts on both roles. */
    public static Optional<IcebergOssGeneratedSourceQualification> icebergOssGeneratedSource(
            String[] args, Path coordinator, Optional<Path> runningWorker)
            throws IOException, GeneralSecurityException {
        var key = argument(args, "--iceberg-oss-generated-source-trust-key");
        var manifest = argument(args, "--iceberg-oss-generated-source-release");
        var localRoot = argument(args, "--iceberg-oss-generated-source-local-root");
        if (key.isEmpty() && manifest.isEmpty() && localRoot.isEmpty()) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || localRoot.isEmpty()) {
            throw new IllegalArgumentException(
                    "Generated OSS source requires signed manifest, trust key and local root");
        }
        var role = TrustedReleaseRole.ICEBERG_OSS_GENERATED_SOURCE;
        var proof = verify(key.orElseThrow(), manifest.orElseThrow(), coordinator, runningWorker,
                Set.of(role)).get(role);
        return Optional.of(IcebergOssGeneratedSourceQualification.fromCohort(
                proof.acceptance().cohorts().iterator().next(), proof.observedArtifacts().inventorySha256(),
                localRoot.orElseThrow().toString()));
    }

    /** Standalone Worker role uses its own Coordinator artifact, not the unrelated Dataset manifest. */
    public static Optional<IcebergOssGeneratedSourceQualification> icebergOssGeneratedSourceWorker(
            String[] args, Path runningWorker) throws IOException, GeneralSecurityException {
        var coordinator = argument(args, "--iceberg-oss-generated-source-coordinator-artifact");
        boolean requested = argument(args, "--iceberg-oss-generated-source-trust-key").isPresent()
                || argument(args, "--iceberg-oss-generated-source-release").isPresent()
                || argument(args, "--iceberg-oss-generated-source-local-root").isPresent();
        if (!requested && coordinator.isEmpty()) return Optional.empty();
        if (!requested || coordinator.isEmpty()) {
            throw new IllegalArgumentException("Generated OSS source requires its independent Coordinator artifact");
        }
        return icebergOssGeneratedSource(args, coordinator.orElseThrow(), Optional.of(runningWorker));
    }

    /** Verify the independent ordinary generated-value reader against the actual packaged role artifacts. */
    public static VerifiedRole verifiedGeneratedValuesRead(Path key, Path manifest, Path coordinator,
            Optional<Path> runningWorker) throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.GENERATED_VALUES_VERSIONED_READ;
        return verify(key, manifest, coordinator, runningWorker, Set.of(role)).get(role);
    }

    /** Verify the independently signed original Blob extent role against the same release artifact owner. */
    public static VerifiedRole verifiedBlobExtent(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        return verifiedBlobExtent(key, manifest, coordinator, Optional.empty());
    }

    /** Worker startup must verify that the same signed artifact is the actual running Worker. */
    public static VerifiedRole verifiedBlobExtent(Path key, Path manifest, Path coordinator,
            Optional<Path> runningWorker) throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK;
        if (!Files.isRegularFile(manifest, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Missing original Blob extent qualification");
        }
        try (var input = Files.newInputStream(manifest, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            var bytes = input.readNBytes(MAX_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_BYTES) throw new IOException("Invalid role deployment size");
            return verify(trustedKey(key), bytes, coordinator, runningWorker, Set.of(role)).get(role);
        }
    }

    /** Independently accepted immutable Meta source frame provider, never the Native DATA role. */
    public static VerifiedRole verifiedMetaSourceFrameProvider(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.META_SOURCE_FRAME_PROVIDER;
        var proof = verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
        if (proof == null) {
            throw new GeneralSecurityException("Missing independently signed Meta source provider policy");
        }
        return proof;
    }

    /** Independently accepted private Meta catalog configuration provider, never a frame or backup role. */
    public static VerifiedRole verifiedMetaCatalogConfigProvider(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.META_CATALOG_CONFIG_PROVIDER;
        var proof = verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
        if (proof == null) {
            throw new GeneralSecurityException("Missing independently signed Meta catalog config provider policy");
        }
        return proof;
    }

    /** Re-read the currently deployed independent measurement authority; absence or replacement is not cached. */
    public static VerifiedRole verifiedGeneratedAnnModel(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        // Single-scope compatibility uses the same bounded, exact manifest verifier as scoped directory reads.
        if (!Files.isRegularFile(manifest, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Missing exact generated ANN scope manifest");
        }
        try (var input = Files.newInputStream(manifest, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            return verifiedGeneratedAnnModel(key, input, coordinator);
        }
    }

    /** An original scoped file already opened beneath a checked operator-owned directory descriptor. */
    public static VerifiedRole verifiedGeneratedAnnModel(Path key, java.io.InputStream manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var trusted = trustedKey(key);
        var bytes = manifest.readNBytes(MAX_BYTES + 1);
        if (bytes.length == 0 || bytes.length > MAX_BYTES) throw new IOException("Invalid deployment file size");
        var role = TrustedReleaseRole.GENERATED_ANN_MODEL_ARTIFACT;
        return verify(trusted, bytes, coordinator, Optional.empty(), Set.of(role)).get(role);
    }

    /** Verify the independent generated-value writer against both packaged role artifacts. */
    public static VerifiedRole verifiedGeneratedValuesOutput(Path key, Path manifest, Path coordinator,
            Optional<Path> runningWorker) throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.GENERATED_VALUES_VERSIONED_OUTPUT;
        return verify(key, manifest, coordinator, runningWorker, Set.of(role)).get(role);
    }

    /** Verify the independent Native index writer against the packaged Coordinator and Worker. */
    public static VerifiedRole verifiedNativeIndexOutput(
            Path key, Path manifest, Path coordinator, Optional<Path> runningWorker)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.NATIVE_INDEX_VERSIONED_OUTPUT;
        return verify(key, manifest, coordinator, runningWorker, Set.of(role)).get(role);
    }

    /** Verify the independently signed index reader against the actual running Worker artifact. */
    public static VerifiedRole verifiedNativeIndexRead(Path key, Path manifest, Path coordinator, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.NATIVE_INDEX_VERSIONED_READ;
        return verify(key, manifest, coordinator, Optional.of(runningWorker), Set.of(role)).get(role);
    }

    /** Verify one reader deployment at the Coordinator without borrowing the writer's role. */
    public static VerifiedRole verifiedNativeIndexReadAtCoordinator(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.NATIVE_INDEX_VERSIONED_READ;
        return verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
    }

    /** Separate private remote witness proof, verified against both original artifacts. */
    public static VerifiedRole verifiedGeneratedInputWitnessVersionedRead(Path key, Path manifest, Path coordinator,
            Optional<Path> runningWorker) throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.GENERATED_INPUT_WITNESS_VERSIONED_READ;
        return verify(key, manifest, coordinator, runningWorker, Set.of(role)).get(role);
    }

    /** One independent local generated witness reader, with both running role artifacts verified. */
    public static VerifiedRole verifiedGeneratedInputWitnessRead(Path key, Path manifest, Path coordinator,
            Path runningWorker) throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.GENERATED_INPUT_WITNESS_LOCAL_READ;
        return verify(key, manifest, coordinator, Optional.of(runningWorker), Set.of(role)).get(role);
    }

    /** The Coordinator verifies the same signed role without borrowing other read qualifications. */
    public static VerifiedRole verifiedGeneratedInputWitnessReadAtCoordinator(Path key, Path manifest, Path coordinator)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.GENERATED_INPUT_WITNESS_LOCAL_READ;
        return verify(key, manifest, coordinator, Optional.empty(), Set.of(role)).get(role);
    }

    /** One independent planner proof. Finalization and Dataset roles are not accepted by this entry. */
    public static VerifiedRole verifiedLancePlanner(Path key, Path manifest, Path coordinator, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var role = TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER;
        return verify(key, manifest, coordinator, Optional.of(runningWorker), java.util.Set.of(role)).get(role);
    }

    /** A packaged finalize Worker has exactly one independent role for the original release. */
    public static VerifiedRole verifiedLanceFinalizationWorker(Path key, Path manifest, Path coordinator,
            Path runningWorker) throws IOException, GeneralSecurityException {
        var roles = verify(key, manifest, coordinator, Optional.of(runningWorker),
                java.util.Set.of(TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER,
                        TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER));
        if (roles.size() != 1) {
            throw new GeneralSecurityException("Expected exactly one producer or independent observer Worker role");
        }
        return roles.values().iterator().next();
    }

    /** The Coordinator requires all three independently accepted Lance maintenance roles. */
    public static Map<TrustedReleaseRole, VerifiedRole> verifiedLanceCompaction(Path key, Path manifest,
            Path runningCoordinator) throws IOException, GeneralSecurityException {
        var expected = java.util.Set.of(TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER,
                TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER, TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER);
        var verified = verify(key, manifest, runningCoordinator, Optional.empty(), expected);
        if (!verified.keySet().equals(expected)) {
            throw new GeneralSecurityException("Missing independent Lance planning, producer or observer evidence");
        }
        return verified;
    }

    /**
     * Load only the existing exact FILE roles for an explicit isolated deployment. The Worker needs
     * preparation and read evidence only; the Coordinator also needs its independent Native child evidence.
     * No default launcher calls this method, and role verification does not select a Worker or grant access.
     */
    public static Map<TrustedReleaseRole, VerifiedRole> verifiedExactStage(Path key, Path manifest,
            Path coordinator, Optional<Path> runningWorker) throws IOException, GeneralSecurityException {
        var preparation = TrustedReleaseRole.FILE_EXACT_STAGE_PREPARATION;
        var read = TrustedReleaseRole.FILE_FROZEN_STAGE_READ;
        var child = TrustedReleaseRole.FILE_FROZEN_NATIVE_CHILD;
        var expected = runningWorker.isPresent() ? Set.of(preparation, read) : Set.of(preparation, read, child);
        var roles = verify(key, manifest, coordinator, runningWorker, expected);
        if (!roles.keySet().equals(expected)) {
            throw new GeneralSecurityException("Missing independent exact FILE deployment evidence");
        }
        var prepared = roles.get(preparation);
        var frozen = roles.get(read);
        var reports = roles.values().stream().map(role -> role.acceptance().acceptanceSha256()).distinct().count();
        if (reports != expected.size()
                || !prepared.exactStageBackendSha256().equals(frozen.frozenStageReadBackendSha256())) {
            throw new GeneralSecurityException("Exact FILE deployment requires independent reports for its storage");
        }
        return roles;
    }

    private static Path absolute(String name) {
        Path path = Path.of(name);
        if (!path.isAbsolute()) throw new IllegalArgumentException("Expected absolute role deployment path");
        return path;
    }

    private static byte[] read(Path file) throws IOException {
        if (!Files.isRegularFile(file)) throw new IOException("Missing role deployment file");
        try (var input = Files.newInputStream(file)) {
            var bytes = input.readNBytes(MAX_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_BYTES) throw new IOException("Invalid deployment file size");
            return bytes;
        }
    }
}
