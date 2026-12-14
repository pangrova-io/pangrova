package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.server.worker.bootstrap.PangrovaWorkerMain;
import org.pangrova.server.worker.bootstrap.TrustedFrozenStageReadWorkerRelease;
import org.pangrova.server.worker.bootstrap.TrustedOfficialIndexWorkerRelease;
import org.pangrova.server.worker.embedding.EmbeddedWorker;
import org.pangrova.transport.http.tls.PemMutualTls;
import org.pangrova.worker.bootstrap.ownership.WorkerFrozenStageReadDeployment;
import org.pangrova.worker.catalog.CompactionStageChannel;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateEncodingException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;

/** Isolated process fixture for the packaged original Worker and private Stage mTLS route. */
public final class FrozenStageWorkerFixtureMain {
    static final String DIRECTORY_PROPERTY = "pangrova.test.frozen-stage-worker";
    private static final int MAX_PEER_CREDENTIAL_BYTES = 4096;

    record Deployment(String coordinatorArtifact, String controlOrigin, String coordinatorCertificate,
            String testRootCa, String peerCredentialFile, Map<String, String> storage,
            FileCapabilityKeys keys, int maxConcurrent) {}

    private FrozenStageWorkerFixtureMain() {}

    public static void main(String[] args) throws Exception {
        var config = ServerConfigurationLoader.load(args, "worker.yml");
        var root = Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath();
        var deployment = JsonMapperFactory.shared().readValue(root.resolve("worker-deployment.json").toFile(),
                Deployment.class);
        var verified = VerifiedRoleDeployment.verifiedExactStage(root.resolve("trust-key"),
                root.resolve("worker-release.json"), Path.of(deployment.coordinatorArtifact()).toRealPath(),
                Optional.of(VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class)));
        if (!config.getBoolean(WorkerOptions.TRANSPORT_TLS_ENABLED)) {
            throw new IllegalStateException("Exact Stage Worker fixture requires its original TLS identity");
        }
        var clientTls = PemMutualTls.context(
                Path.of(config.getString(WorkerOptions.TRANSPORT_TLS_CERTIFICATE_CHAIN_PATH)),
                Path.of(config.getString(WorkerOptions.TRANSPORT_TLS_PRIVATE_KEY_PATH)),
                Path.of(deployment.testRootCa()).toRealPath());
        var control = URI.create(deployment.controlOrigin());
        String peer = peerCredential(Path.of(deployment.peerCredentialFile()).toRealPath());
        if (peer.equals(config.getString(WorkerOptions.INTERNAL_AUTH_SECRET))) {
            throw new IllegalArgumentException("The Stage peer credential must be distinct from internal auth");
        }
        String originalCoordinator = originalCertificateDigest(Path.of(deployment.coordinatorCertificate()).toRealPath());
        var secrets = SecretResolverRegistry.discover(PangrovaWorkerMain.class.getClassLoader());
        var factory = WorkerFrozenStageReadDeployment.configuredFactory(
                new FileStorageConfig(deployment.storage()), deployment.keys(), secrets,
                () -> new CompactionStageChannel(control, peer, deployment.maxConcurrent(), clientTls),
                certificate -> matchesCertificate(certificate, originalCoordinator));
        var preparation = verified.get(TrustedReleaseRole.FILE_EXACT_STAGE_PREPARATION);
        var enrollment = new TrustedFrozenStageReadWorkerRelease.Enrollment(preparation,
                verified.get(TrustedReleaseRole.FILE_FROZEN_STAGE_READ), factory, deployment.maxConcurrent());
        var coordinator = URI.create(config.getString(WorkerOptions.COORDINATOR_URL));
        try (var worker = EmbeddedWorker.startQualifiedRelease(config, coordinator.getPort(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty(), TrustedOfficialIndexWorkerRelease.unavailable(),
                Optional.empty(), Optional.of(preparation), Optional.of(enrollment))) {
            var hook = new Thread(worker::closeForProcessExit, "exact-stage-worker-fixture-stop");
            Runtime.getRuntime().addShutdownHook(hook);
            try {
                new CountDownLatch(1).await();
            } finally {
                Runtime.getRuntime().removeShutdownHook(hook);
            }
        }
    }

    static String peerCredential(Path file) throws IOException {
        try (var input = Files.newInputStream(file)) {
            byte[] bytes = input.readNBytes(MAX_PEER_CREDENTIAL_BYTES + 1);
            String value = new String(bytes, StandardCharsets.UTF_8).strip();
            if (value.isEmpty() || bytes.length > MAX_PEER_CREDENTIAL_BYTES) {
                throw new IOException("Invalid exact Stage peer credential file");
            }
            return value;
        }
    }

    static String originalCertificateDigest(Path file) throws Exception {
        try (var input = Files.newInputStream(file)) {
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
