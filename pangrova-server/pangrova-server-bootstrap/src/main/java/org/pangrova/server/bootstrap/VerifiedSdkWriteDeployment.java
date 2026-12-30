package org.pangrova.server.bootstrap;

import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.pangrova.protocol.catalog.OriginalSdkWriteQualification;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;
import java.util.Set;

/** Independent startup evidence for authoritative original SDK catalog writes on both packaged roles. */
public final class VerifiedSdkWriteDeployment {
    private static TrustedReleaseRole role(OriginalSdkWriter writer) {
        return switch (writer) {
            case PAIMON_211 -> TrustedReleaseRole.PAIMON_ORIGINAL_SDK_WRITE;
            case ICEBERG_112 -> TrustedReleaseRole.ICEBERG_ORIGINAL_SDK_WRITE;
        };
    }

    private static String flag(OriginalSdkWriter writer, String suffix) {
        return "--" + writer.connectorId() + "-write-" + suffix;
    }

    private final OriginalSdkWriteQualification qualification;
    private final Path drafts;
    private final String acceptanceSha256;

    private VerifiedSdkWriteDeployment(OriginalSdkWriter writer,
            TrustedReleaseEvidence.VerifiedRole proof, Path drafts) {
        this.qualification = new OriginalSdkWriteQualification(writer, proof.acceptance().cohorts(),
                proof.observedArtifacts().inventorySha256());
        this.drafts = drafts;
        this.acceptanceSha256 = proof.acceptance().acceptanceSha256();
    }

    public OriginalSdkWriteQualification qualification() { return qualification; }

    /** SHA-256 of the independently verified original SDK release acceptance report. */
    public String acceptanceSha256() { return acceptanceSha256; }

    public Path drafts() { return drafts; }

    /** Verify the running Coordinator against independent write evidence. */
    public static Optional<VerifiedSdkWriteDeployment> coordinator(OriginalSdkWriter writer,
            String[] args, Path runningCoordinator)
            throws IOException, GeneralSecurityException {
        if (VerifiedRoleDeployment.argument(args, flag(writer, "coordinator-artifact")).isPresent()) {
            throw new IllegalArgumentException(writer + " writes require the running Coordinator");
        }
        return load(writer, args, Optional.of(runningCoordinator), Optional.empty());
    }

    /** Verify the running Worker and provisioned Coordinator artifact together. */
    public static Optional<VerifiedSdkWriteDeployment> worker(OriginalSdkWriter writer,
            String[] args, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var coordinator = VerifiedRoleDeployment.argument(args, flag(writer, "coordinator-artifact"));
        return load(writer, args, coordinator, Optional.of(runningWorker));
    }

    private static Optional<VerifiedSdkWriteDeployment> load(OriginalSdkWriter writer, String[] args,
            Optional<Path> coordinator,
            Optional<Path> worker) throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, flag(writer, "trust-key"));
        var manifest = VerifiedRoleDeployment.argument(args, flag(writer, "release"));
        var directory = VerifiedRoleDeployment.argument(args, flag(writer, "drafts"));
        if (key.isEmpty() && manifest.isEmpty() && directory.isEmpty()
                && (worker.isEmpty() || coordinator.isEmpty())) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || directory.isEmpty() || coordinator.isEmpty()) {
            throw new IllegalArgumentException("Incomplete independent write deployment for " + writer);
        }
        var drafts = directory.orElseThrow().toRealPath();
        if (!Files.isDirectory(drafts) || !Files.isWritable(drafts)) {
            throw new IllegalArgumentException("Expected an owned writable draft directory for " + writer);
        }
        var expectedRole = role(writer);
        var proof = VerifiedRoleDeployment.verify(key.orElseThrow(), manifest.orElseThrow(),
                coordinator.orElseThrow(), worker, Set.of(expectedRole)).get(expectedRole);
        return Optional.of(new VerifiedSdkWriteDeployment(writer, proof, drafts));
    }
}
