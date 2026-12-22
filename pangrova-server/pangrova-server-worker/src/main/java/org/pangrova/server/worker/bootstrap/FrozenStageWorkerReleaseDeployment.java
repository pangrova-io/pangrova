package org.pangrova.server.worker.bootstrap;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.worker.bootstrap.ownership.WorkerFrozenStageReadDeployment;
import org.pangrova.worker.transport.CompactionStageChannel;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateEncodingException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Objects;
import java.util.Optional;

/** Installs only the two original private FILE roles proven against this Worker distribution. */
final class FrozenStageWorkerReleaseDeployment {
    private static final int MAX_PEER_CREDENTIAL_BYTES = 4096;
    private static final int MAX_SETTINGS_BYTES = 32 * 1024;

    record Deployment(String controlOrigin, Path coordinatorCertificate, Path rootCa,
            Path peerCredentialFile, WorkerFrozenStageReadDeployment.KeyReferences keys, int maxConcurrent) {
        Deployment {
            var origin = URI.create(controlOrigin);
            if (!"https".equals(origin.getScheme()) || origin.getHost() == null || origin.getRawUserInfo() != null
                    || origin.getRawQuery() != null || origin.getRawFragment() != null
                    || (!origin.getRawPath().isEmpty() && !"/".equals(origin.getRawPath()))) {
                throw new IllegalArgumentException("Frozen FILE read requires the private HTTPS control origin");
            }
            if (maxConcurrent < 1 || maxConcurrent > 8) {
                throw new IllegalArgumentException("Frozen FILE read requires bounded Worker concurrency");
            }
            Objects.requireNonNull(coordinatorCertificate, "exact Stage Coordinator certificate");
            Objects.requireNonNull(rootCa, "exact Stage trusted roots");
            Objects.requireNonNull(peerCredentialFile, "exact Stage peer credential reference");
            Objects.requireNonNull(keys, "exact Stage key references");
        }
    }

    private FrozenStageWorkerReleaseDeployment() {}

    static Optional<TrustedFrozenStageReadWorkerRelease.Enrollment> load(String[] args, PangrovaConfiguration config,
            FileStorageConfig fileStorage) throws Exception {
        var key = VerifiedRoleDeployment.argument(args, "--exact-stage-worker-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--exact-stage-worker-release");
        var coordinatorArtifact = VerifiedRoleDeployment.argument(args, "--exact-stage-coordinator-artifact");
        var settings = VerifiedRoleDeployment.argument(args, "--exact-stage-worker-settings");
        if (key.isEmpty() && manifest.isEmpty() && coordinatorArtifact.isEmpty() && settings.isEmpty()) {
            return Optional.empty();
        }
        if (key.isEmpty() || manifest.isEmpty() || coordinatorArtifact.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Frozen FILE Worker requires all four explicit deployment paths");
        }
        var verified = VerifiedRoleDeployment.verifiedExactStage(key.orElseThrow(), manifest.orElseThrow(),
                coordinatorArtifact.orElseThrow(),
                Optional.of(VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class)));
        var deployment = readSettings(settings.orElseThrow());
        var clientTls = WorkerCompactionRuntimeBootstrap.stageTls(config, requireFile(deployment.rootCa()), true);
        var control = URI.create(deployment.controlOrigin());
        String peer = peerCredential(deployment.peerCredentialFile());
        if (peer.equals(config.getString(WorkerOptions.INTERNAL_AUTH_SECRET))) {
            throw new IllegalArgumentException("The Stage peer credential must be distinct from internal auth");
        }
        String originalCoordinator = originalCertificateDigest(deployment.coordinatorCertificate());
        var factory = WorkerFrozenStageReadDeployment.configuredFactory(
                fileStorage, deployment.keys(),
                () -> new CompactionStageChannel(control, peer, deployment.maxConcurrent(), clientTls),
                certificate -> matchesCertificate(certificate, originalCoordinator));
        var preparation = verified.get(TrustedReleaseRole.FILE_EXACT_STAGE_PREPARATION);
        var enrollment = new TrustedFrozenStageReadWorkerRelease.Enrollment(preparation,
                verified.get(TrustedReleaseRole.FILE_FROZEN_STAGE_READ), factory, deployment.maxConcurrent());
        return Optional.of(enrollment);
    }

    static Deployment readSettings(Path settings) throws IOException {
        try (var input = Files.newInputStream(requireFile(settings))) {
            byte[] bytes = input.readNBytes(MAX_SETTINGS_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_SETTINGS_BYTES) {
                throw new IOException("Invalid Frozen FILE Worker local configuration size");
            }
            // Cluster-scoped SecretReference intentionally has no tenant. Required local fields
            // are checked by the typed constructors rather than globally rejecting nested nulls.
            return JsonMapperFactory.create().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readValue(bytes, Deployment.class);
        }
    }

    private static Path requireFile(Path path) {
        if (path == null || !path.isAbsolute() || !Files.isRegularFile(path)) {
            throw new IllegalArgumentException("Frozen FILE Worker requires existing absolute deployment paths");
        }
        return path;
    }

    static String peerCredential(Path file) throws IOException {
        try (var input = Files.newInputStream(requireFile(file))) {
            byte[] bytes = input.readNBytes(MAX_PEER_CREDENTIAL_BYTES + 1);
            String value = new String(bytes, StandardCharsets.UTF_8).strip();
            if (value.isEmpty() || bytes.length > MAX_PEER_CREDENTIAL_BYTES) {
                throw new IOException("Invalid exact Stage peer credential file");
            }
            return value;
        }
    }

    static String originalCertificateDigest(Path file) throws Exception {
        try (var input = Files.newInputStream(requireFile(file))) {
            var leaf = CertificateFactory.getInstance("X.509").generateCertificate(input);
            return Sha256Digests.sha256Hex(leaf.getEncoded());
        }
    }

    static boolean matchesCertificate(X509Certificate certificate, String expected) {
        try {
            return Sha256Digests.equalSha256(expected, Sha256Digests.sha256Hex(certificate.getEncoded()));
        } catch (CertificateEncodingException unavailable) {
            return false;
        }
    }
}
