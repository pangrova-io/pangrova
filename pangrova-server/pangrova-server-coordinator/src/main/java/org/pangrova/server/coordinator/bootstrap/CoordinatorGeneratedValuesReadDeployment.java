package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.server.bootstrap.GeneratedValuesReadConfiguration;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Objects;
import java.util.Optional;

/** Exact independent ordinary generated reader; local trusted deployment pins one current registered process. */
record CoordinatorGeneratedValuesReadDeployment(GeneratedValuesReadConfiguration geometry,
        WorkerExecutionIdentity identity, VerifiedRole proof) {
    record Settings(GeneratedValuesReadConfiguration.Settings read, WorkerExecutionIdentity identity) {}

    CoordinatorGeneratedValuesReadDeployment {
        proof.requireGeneratedValuesRead(geometry.sha256());
        Objects.requireNonNull(identity);
    }

    Enrollment enrollment() {
        return new Enrollment(geometry.tenant(), geometry.workerId(), identity,
                proof.observedArtifacts().inventorySha256(), geometry.maximumReadBytes(), geometry::authorityFor);
    }

    static Optional<CoordinatorGeneratedValuesReadDeployment> load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--generated-values-read-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--generated-values-read-release");
        var settings = VerifiedRoleDeployment.argument(args, "--generated-values-read-settings");
        if (key.isEmpty() && release.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || release.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Generated values read requires three explicit deployment paths");
        }
        var proof = VerifiedRoleDeployment.verifiedGeneratedValuesRead(
                key.orElseThrow(), release.orElseThrow(), coordinator, Optional.empty());
        var input = NativeIndexDeploymentInputs.readTypedSettings(settings.orElseThrow(), Settings.class);
        return Optional.of(new CoordinatorGeneratedValuesReadDeployment(input.read().geometry(),
                input.identity(), proof));
    }
}
