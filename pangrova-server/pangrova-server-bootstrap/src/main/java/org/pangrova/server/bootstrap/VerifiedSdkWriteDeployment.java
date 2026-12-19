package org.pangrova.server.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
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
    private static TrustedReleaseRole role(ConnectorFormat format) {
        return switch (format) {
            case PAIMON -> TrustedReleaseRole.PAIMON_ORIGINAL_SDK_WRITE;
            case ICEBERG -> TrustedReleaseRole.ICEBERG_ORIGINAL_SDK_WRITE;
            default -> throw new IllegalArgumentException("Unsupported original SDK writer " + format);
        };
    }

    private static String flag(ConnectorFormat format, String suffix) {
        return "--" + format.connectorId() + "-write-" + suffix;
    }

    private final OriginalSdkWriteQualification qualification;
    private final Path drafts;

    private VerifiedSdkWriteDeployment(ConnectorFormat format, TrustedReleaseEvidence.VerifiedRole proof, Path drafts) {
        this.qualification = new OriginalSdkWriteQualification(format, proof.acceptance().cohorts(),
                proof.observedArtifacts().inventorySha256());
        this.drafts = drafts;
    }

    public OriginalSdkWriteQualification qualification() { return qualification; }

    public Path drafts() { return drafts; }

    /** Verify the running Coordinator against independent write evidence. */
    public static Optional<VerifiedSdkWriteDeployment> coordinator(ConnectorFormat format,
            String[] args, Path runningCoordinator)
            throws IOException, GeneralSecurityException {
        if (VerifiedRoleDeployment.argument(args, flag(format, "coordinator-artifact")).isPresent()) {
            throw new IllegalArgumentException(format + " writes require the running Coordinator");
        }
        return load(format, args, Optional.of(runningCoordinator), Optional.empty());
    }

    /** Verify the running Worker and provisioned Coordinator artifact together. */
    public static Optional<VerifiedSdkWriteDeployment> worker(ConnectorFormat format,
            String[] args, Path runningWorker)
            throws IOException, GeneralSecurityException {
        var coordinator = VerifiedRoleDeployment.argument(args, flag(format, "coordinator-artifact"));
        return load(format, args, coordinator, Optional.of(runningWorker));
    }

    private static Optional<VerifiedSdkWriteDeployment> load(ConnectorFormat format, String[] args,
            Optional<Path> coordinator,
            Optional<Path> worker) throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, flag(format, "trust-key"));
        var manifest = VerifiedRoleDeployment.argument(args, flag(format, "release"));
        var directory = VerifiedRoleDeployment.argument(args, flag(format, "drafts"));
        if (key.isEmpty() && manifest.isEmpty() && directory.isEmpty()
                && (worker.isEmpty() || coordinator.isEmpty())) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || directory.isEmpty() || coordinator.isEmpty()) {
            throw new IllegalArgumentException("Incomplete independent write deployment for " + format);
        }
        var drafts = directory.orElseThrow().toRealPath();
        if (!Files.isDirectory(drafts) || !Files.isWritable(drafts)) {
            throw new IllegalArgumentException("Expected an owned writable draft directory for " + format);
        }
        var expectedRole = role(format);
        var proof = VerifiedRoleDeployment.verify(key.orElseThrow(), manifest.orElseThrow(),
                coordinator.orElseThrow(), worker, Set.of(expectedRole)).get(expectedRole);
        return Optional.of(new VerifiedSdkWriteDeployment(format, proof, drafts));
    }
}
