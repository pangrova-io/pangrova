package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.server.coordinator.bootstrap.CompactionStageControlTransport;
import org.pangrova.server.coordinator.bootstrap.CoordinatorCompactionDeployment;
import org.pangrova.server.coordinator.bootstrap.CoordinatorCompactionDeploymentFactory;
import org.pangrova.transport.http.tls.PemMutualTls;

import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Install the authenticated FILE routes for preparation and retained reads without compaction grants. */
public final class FrozenStageFixtureControlProvider implements CoordinatorCompactionDeploymentFactory {
    static final String NAME = "frozen-stage-fixture";
    static final String MANIFEST = "manifest";

    record StageControlManifest(int port, String coordinatorChain, String coordinatorKey, String trustedRoot,
            String workerLeaf, String peerCredentialFile, String workerId, WorkerExecutionIdentity execution) {}

    @Override public String providerId() { return NAME; }
    @Override public int apiVersion() { return API_VERSION; }

    @Override
    public CoordinatorCompactionDeployment prepare(Map<String, String> properties,
            IndependentPeerCredentialPolicy credentials) {
        if (!properties.keySet().equals(Set.of(MANIFEST))) {
            throw new IllegalArgumentException("Expected one explicit local Stage fixture manifest");
        }
        try {
            var manifest = Path.of(properties.get(MANIFEST)).toRealPath();
            var binding = JsonMapperFactory.shared().readValue(manifest.toFile(), StageControlManifest.class);
            var peer = new IssuedCompactionStages.Peer(binding.workerId(), binding.execution());
            var token = FrozenStageFixturePeer.peerCredential(Path.of(binding.peerCredentialFile()).toRealPath());
            credentials.requireIndependent(token);
            byte[] expectedAuthorization = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
            Sha256Digests.requireSha256(binding.workerLeaf(), "registered Stage Worker TLS leaf");
            var tls = PemMutualTls.context(Path.of(binding.coordinatorChain()).toRealPath(),
                    Path.of(binding.coordinatorKey()).toRealPath(), Path.of(binding.trustedRoot()).toRealPath());
            if (binding.port() <= 0) throw new IllegalArgumentException("Expected a fixed Stage fixture port");
            var transport = new CompactionStageControlTransport.Settings(
                    new InetSocketAddress(InetAddress.getByName("127.0.0.1"), binding.port()), tls,
                    8, 2, 8, Duration.ofSeconds(10));
            return new CoordinatorCompactionDeployment(ignored -> Optional.empty(),
                    (worker, security, work) -> Optional.empty(), 1, Duration.ofSeconds(15),
                    roles -> CompactionStageControlTransport.startMutualTls(transport,
                            (session, authorization) -> authenticates(session, authorization, expectedAuthorization,
                                    binding.workerLeaf()) ? Optional.of(peer) : Optional.empty(),
                            roles.withFrozenStageRead(List.of())));
        } catch (java.io.IOException failure) {
            throw new IllegalArgumentException("Cannot read the isolated Stage fixture transport", failure);
        }
    }

    private static boolean authenticates(SSLSession session, String authorization, byte[] expected, String workerLeaf) {
        if (session == null || authorization == null
                || !MessageDigest.isEqual(expected, authorization.getBytes(StandardCharsets.UTF_8))) {
            return false;
        }
        try {
            var certificates = session.getPeerCertificates();
            return certificates.length > 0 && certificates[0] instanceof X509Certificate leaf
                    && FrozenStageFixturePeer.matchesCertificate(leaf, workerLeaf);
        } catch (SSLPeerUnverifiedException unavailable) {
            return false;
        }
    }
}
