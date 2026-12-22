package org.pangrova.server.worker.bootstrap;

import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.worker.bootstrap.WorkerBootstrap;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

final class LancePlanningReleaseDeployment {
    static final String TRUST = "--lance-planner-trust-key";
    static final String MANIFEST = "--lance-planner-release";
    static final String COORDINATOR = "--lance-planner-coordinator-artifact";
    static final String PEER = "--lance-planner-coordinator-leaf";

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
        return new Accepted(release, LanceCoordinatorLeaf.read(peer));
    }

    record Accepted(TrustedLanceRecordedPlanningWorkerRelease role, String coordinatorLeafSha256) {
        LanceRecordedPlanningWorkerRole bind(WorkerBootstrap bootstrap) {
            return new LanceRecordedPlanningWorkerRole(role,
                    certificate -> LanceCoordinatorLeaf.require(certificate, coordinatorLeafSha256), () -> {
                var tasks = bootstrap.getTaskManager();
                if (!bootstrap.isStarted() || tasks == null) {
                    throw new IllegalStateException("Lance planner Worker is not serving");
                }
                tasks.requireControlPlaneRegistration();
            });
        }
    }
}
