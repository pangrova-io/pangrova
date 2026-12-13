package org.pangrova.server.worker.bootstrap;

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

    static Accepted verify(Path trust, Path manifest, Path coordinator, Path peer, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var release = new TrustedLanceFinalizationWorkerRelease(
                VerifiedRoleDeployment.verifiedLanceFinalizationWorker(trust, manifest, coordinator, runningWorker));
        return new Accepted(release, LanceCoordinatorLeaf.read(peer));
    }

    record Accepted(TrustedLanceFinalizationWorkerRelease role, String coordinatorLeafSha256) {
        /** Compose the installed Worker catalog with the same admitted authority for both source and Native checks. */
        LanceFinalizationWorkerRole bindInstalledCatalog(
                java.util.function.BiFunction<org.pangrova.connector.api.metadata.SourceCatalogDeclaration,
                        String, org.pangrova.connector.api.metadata.ManagedSourceCatalog> authority,
                int maxConcurrent) {
            return new LanceFinalizationWorkerRole(role, authority, (channel, catalogs, accessors) -> {
                var local = org.pangrova.worker.catalog.LanceFinalizationTaskClient.catalogOriginal(channel,
                        catalogs.lanceFinalizationLocalCatalog(authority, accessors));
                return (certificate, command) -> {
                    LanceCoordinatorLeaf.require(certificate, coordinatorLeafSha256);
                    role.qualification().requireRole(command.role());
                    return local.resolve(certificate, command);
                };
            }, maxConcurrent);
        }

        LanceFinalizationWorkerRole bind(
                java.util.function.BiFunction<org.pangrova.connector.api.metadata.SourceCatalogDeclaration,
                        String, org.pangrova.connector.api.metadata.ManagedSourceCatalog> authority,
                org.pangrova.worker.catalog.LanceFinalizationTaskClient.LocalResolver local, int maxConcurrent) {
            return new LanceFinalizationWorkerRole(role, authority, (certificate, command) -> {
                LanceCoordinatorLeaf.require(certificate, coordinatorLeafSha256);
                role.qualification().requireRole(command.role());
                return local.resolve(certificate, command);
            }, maxConcurrent);
        }
    }
}
