package org.pangrova.server.bootstrap;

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
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Strict operator-provisioned Dataset evidence shared by Coordinator and Worker startup. */
public final class VerifiedDatasetDeployment {
    public static final String KEY = "--dataset-trust-key";
    public static final String MANIFEST = "--dataset-release";
    private static final int MAX_BYTES = 128 * 1024;
    private static final int MAX_ROLES = 6;

    private VerifiedDatasetDeployment() {}

    private record Proof(Acceptance acceptance, String signature, String report) {}

    private record Deployment(int version, Release release, String workerArtifact, String nativeLibrary,
            String registeredWorkerInventory, List<Proof> proofs) {}

    /** Co-locates proof identity with the artifact the role is actually executing. */
    public static Path runningArtifact(Class<?> entry) throws URISyntaxException, IOException {
        var source = entry.getProtectionDomain().getCodeSource();
        if (source == null) throw new IOException("Missing running Dataset deployment artifact");
        return Path.of(source.getLocation().toURI());
    }

    /** Read one explicit absolute path without accepting duplicate options or inline values. */
    public static Optional<Path> argument(String[] args, String option) {
        Path value = null;
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith(option + "=")) {
                throw new IllegalArgumentException("Dataset deployment options require separate path arguments");
            }
            if (!option.equals(args[i])) continue;
            if (value != null || i + 1 == args.length) {
                throw new IllegalArgumentException("Missing or repeated Dataset deployment option");
            }
            value = absolute(args[++i]);
        }
        return Optional.ofNullable(value);
    }

    /** Verify all supplied roles while the caller selects which of them its launcher may install. */
    public static Map<TrustedReleaseRole, VerifiedRole> verify(Path key, Path manifest, Path coordinator,
            Optional<Path> runningWorker) throws IOException, GeneralSecurityException {
        var trusted = KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(read(key)));
        var deployment = JsonMapperFactory.create().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .readValue(read(manifest), Deployment.class);
        if (deployment.version() != 1 || deployment.proofs().isEmpty() || deployment.proofs().size() > MAX_ROLES) {
            throw new IllegalArgumentException("Invalid Dataset deployment version or proof count");
        }
        Path declaredWorker = absolute(deployment.workerArtifact());
        Path worker = runningWorker.orElse(declaredWorker);
        if (runningWorker.isPresent() && !Files.isSameFile(worker, declaredWorker)) {
            throw new GeneralSecurityException("Dataset deployment Worker differs from the running artifact");
        }
        var roles = new EnumMap<TrustedReleaseRole, VerifiedRole>(TrustedReleaseRole.class);
        for (var proof : deployment.proofs()) {
            var role = proof.acceptance().role();
            switch (role) {
                case DATASET_PHYSICAL_VECTOR, DATASET_TERMINAL_EXPORT, DATASET_COMPUTE_EXPORT,
                        DATASET_PUBLIC_MATERIALIZED, LANCE_OSS_SELECTED_PARTITION_READ, PAIMON_OSS_LOGICAL_READ -> {
                    if (roles.containsKey(role)) throw new IllegalArgumentException("Duplicate Dataset role");
                }
                default -> throw new IllegalArgumentException("Unexpected Dataset role");
            }
            var observed = new Observation(deployment.release(), coordinator, worker,
                    absolute(deployment.nativeLibrary()), absolute(deployment.registeredWorkerInventory()),
                    absolute(proof.report()));
            roles.put(role, TrustedReleaseEvidence.verify(trusted, proof.acceptance(),
                    Base64.getDecoder().decode(proof.signature()), observed));
        }
        return Map.copyOf(roles);
    }

    private static Path absolute(String name) {
        Path path = Path.of(name);
        if (!path.isAbsolute()) throw new IllegalArgumentException("Expected absolute Dataset deployment path");
        return path;
    }

    private static byte[] read(Path file) throws IOException {
        if (!Files.isRegularFile(file)) throw new IOException("Missing Dataset deployment file");
        try (var input = Files.newInputStream(file)) {
            var bytes = input.readNBytes(MAX_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_BYTES) throw new IOException("Invalid deployment file size");
            return bytes;
        }
    }
}
