package org.pangrova.server.bootstrap;

import org.pangrova.protocol.catalog.PaimonOriginalWriteQualification;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;
import java.util.Set;

/** Independent startup evidence for authoritative Paimon catalog writes on both packaged roles. */
public final class VerifiedPaimonWriteDeployment {
    private static final TrustedReleaseRole ROLE = TrustedReleaseRole.PAIMON_ORIGINAL_SDK_WRITE;
    private static final String COORDINATOR = "--paimon-write-coordinator-artifact";
    private final PaimonOriginalWriteQualification qualification;
    private final Path drafts;

    private VerifiedPaimonWriteDeployment(TrustedReleaseEvidence.VerifiedRole proof, Path drafts) {
        this.qualification = new PaimonOriginalWriteQualification(proof.acceptance().cohorts(),
                proof.observedArtifacts().inventorySha256());
        this.drafts = drafts;
    }

    public PaimonOriginalWriteQualification qualification() { return qualification; }

    public Path drafts() { return drafts; }

    /** Verify the running Coordinator against independent write evidence. */
    public static Optional<VerifiedPaimonWriteDeployment> coordinator(String[] args, Path runningCoordinator)
            throws IOException, GeneralSecurityException {
        if (VerifiedRoleDeployment.argument(args, COORDINATOR).isPresent()) {
            throw new IllegalArgumentException("Paimon writes require the running Coordinator");
        }
        return load(args, Optional.of(runningCoordinator), Optional.empty());
    }

    /** Verify the running Worker and provisioned Coordinator artifact together. */
    public static Optional<VerifiedPaimonWriteDeployment> worker(String[] args, Path runningWorker)
            throws IOException, GeneralSecurityException {
        return load(args, VerifiedRoleDeployment.argument(args, COORDINATOR), Optional.of(runningWorker));
    }

    private static Optional<VerifiedPaimonWriteDeployment> load(String[] args, Optional<Path> coordinator,
            Optional<Path> worker) throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--paimon-write-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--paimon-write-release");
        var directory = VerifiedRoleDeployment.argument(args, "--paimon-write-drafts");
        if (key.isEmpty() && manifest.isEmpty() && directory.isEmpty()
                && (worker.isEmpty() || coordinator.isEmpty())) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || directory.isEmpty() || coordinator.isEmpty()) {
            throw new IllegalArgumentException("Incomplete independent Paimon write deployment");
        }
        var drafts = directory.orElseThrow().toRealPath();
        if (!Files.isDirectory(drafts) || !Files.isWritable(drafts)) {
            throw new IllegalArgumentException("Expected an owned writable Paimon draft directory");
        }
        var proof = VerifiedRoleDeployment.verify(key.orElseThrow(), manifest.orElseThrow(),
                coordinator.orElseThrow(), worker, Set.of(ROLE)).get(ROLE);
        return Optional.of(new VerifiedPaimonWriteDeployment(proof, drafts));
    }
}
