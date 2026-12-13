package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.worker.bootstrap.WorkerBootstrap;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.cert.CertificateEncodingException;
import java.security.cert.CertificateFactory;
import java.util.Optional;

final class LancePlanningReleaseDeployment {
    static final String TRUST = "--lance-planner-trust-key";
    static final String MANIFEST = "--lance-planner-release";
    static final String COORDINATOR = "--lance-planner-coordinator-artifact";
    static final String PEER = "--lance-planner-coordinator-leaf";
    private static final int MAX_CERT_BYTES = 64 * 1024;

    private LancePlanningReleaseDeployment() {}

    static Optional<Accepted> load(String[] args) throws IOException, GeneralSecurityException, URISyntaxException {
        var trust = VerifiedRoleDeployment.argument(args, TRUST);
        var manifest = VerifiedRoleDeployment.argument(args, MANIFEST);
        var coordinator = VerifiedRoleDeployment.argument(args, COORDINATOR);
        var peer = VerifiedRoleDeployment.argument(args, PEER);
        if (trust.isEmpty() && manifest.isEmpty() && coordinator.isEmpty() && peer.isEmpty()) return Optional.empty();
        if (trust.isEmpty() || manifest.isEmpty() || coordinator.isEmpty() || peer.isEmpty()) {
            throw new IllegalArgumentException("Lance planner requires its role proof and original Coordinator leaf");
        }
        return Optional.of(verify(trust.orElseThrow(), manifest.orElseThrow(), coordinator.orElseThrow(),
                peer.orElseThrow(), VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class)));
    }

    static Accepted verify(Path trust, Path manifest, Path coordinator, Path peer, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var release = new TrustedLanceRecordedPlanningWorkerRelease(
                VerifiedRoleDeployment.verifiedLancePlanner(trust, manifest, coordinator, runningWorker));
        if (!peer.isAbsolute() || !Files.isRegularFile(peer)) {
            throw new IOException("Expected a mounted original Coordinator planner TLS leaf");
        }
        try (var input = Files.newInputStream(peer)) {
            var bytes = input.readNBytes(MAX_CERT_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_CERT_BYTES) {
                throw new IOException("Invalid original Coordinator planner TLS leaf size");
            }
            var entries = CertificateFactory.getInstance("X.509")
                    .generateCertificates(new java.io.ByteArrayInputStream(bytes));
            if (entries.size() != 1) {
                throw new IOException("Expected exactly one original Coordinator planner TLS leaf");
            }
            return new Accepted(release, Sha256Digests.sha256Hex(entries.iterator().next().getEncoded()));
        }
    }

    record Accepted(TrustedLanceRecordedPlanningWorkerRelease role, String coordinatorLeafSha256) {
        LanceRecordedPlanningWorkerRole bind(WorkerBootstrap bootstrap) {
            return new LanceRecordedPlanningWorkerRole(role, certificate -> {
                try {
                    if (!Sha256Digests.matchesSha256(certificate.getEncoded(), coordinatorLeafSha256)) {
                        throw new IllegalStateException(
                                "Lance planner Coordinator certificate differs from deployment");
                    }
                } catch (CertificateEncodingException failure) {
                    throw new IllegalStateException("Cannot validate original Lance planner Coordinator", failure);
                }
            }, () -> {
                var tasks = bootstrap.getTaskManager();
                if (!bootstrap.isStarted() || tasks == null) {
                    throw new IllegalStateException("Lance planner Worker is not serving");
                }
                tasks.requireControlPlaneRegistration();
            });
        }
    }
}
