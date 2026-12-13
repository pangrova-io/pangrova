package org.pangrova.server.worker.bootstrap;

import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Packaged producer/observer proof, separate from the Worker-local Native runtime and original task. */
final class LanceFinalizationReleaseDeployment {
    static final String TRUST = "--lance-finalizer-trust-key";
    static final String MANIFEST = "--lance-finalizer-release";
    static final String COORDINATOR = "--lance-finalizer-coordinator-artifact";
    static final String PEER = "--lance-finalizer-coordinator-leaf";

    private LanceFinalizationReleaseDeployment() {}

    static Optional<Accepted> load(String[] args) throws IOException, GeneralSecurityException, URISyntaxException {
        var trust = VerifiedRoleDeployment.argument(args, TRUST);
        var manifest = VerifiedRoleDeployment.argument(args, MANIFEST);
        var coordinator = VerifiedRoleDeployment.argument(args, COORDINATOR);
        var peer = VerifiedRoleDeployment.argument(args, PEER);
        if (trust.isEmpty() && manifest.isEmpty() && coordinator.isEmpty() && peer.isEmpty()) return Optional.empty();
        if (trust.isEmpty() || manifest.isEmpty() || coordinator.isEmpty() || peer.isEmpty()) {
            throw new IllegalArgumentException("Lance finalizer needs its role proof and original Coordinator leaf");
        }
        return Optional.of(verify(trust.orElseThrow(), manifest.orElseThrow(), coordinator.orElseThrow(),
                peer.orElseThrow(), VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class)));
    }

    static Optional<LanceFinalizationWorkerRole> loadConfigured(String[] args, PangrovaConfiguration configuration)
            throws IOException, GeneralSecurityException, URISyntaxException {
        var verified = load(args);
        if (verified.isEmpty()) return Optional.empty();
        var stages = WorkerCompactionRuntimeBootstrap.read(configuration).orElseThrow(() ->
                new IllegalStateException("Lance finalization requires configured compaction stage control"));
        return verified.map(role -> role.bindInstalledCatalog(stages.concurrent()));
    }

    static Accepted verify(Path trust, Path manifest, Path coordinator, Path peer, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var release = new TrustedLanceFinalizationWorkerRelease(
                VerifiedRoleDeployment.verifiedLanceFinalizationWorker(trust, manifest, coordinator, runningWorker));
        return new Accepted(release, LanceCoordinatorLeaf.read(peer));
    }

    record Accepted(TrustedLanceFinalizationWorkerRelease role, String coordinatorLeafSha256) {
        /** Composes the installed local provider with the original Coordinator's durable task authority. */
        LanceFinalizationWorkerRole bindInstalledCatalog(int maxConcurrent) {
            return new LanceFinalizationWorkerRole(role, (channel, catalogs, accessors) -> {
                var local = org.pangrova.worker.catalog.LanceFinalizationTaskClient.catalogOriginal(channel,
                        catalogs.lanceFinalizationLocalCatalog(accessors));
                return (certificate, command) -> {
                    LanceCoordinatorLeaf.require(certificate, coordinatorLeafSha256);
                    role.qualification().requireRole(command.role());
                    return local.resolve(certificate, command);
                };
            }, maxConcurrent);
        }

    }
}
