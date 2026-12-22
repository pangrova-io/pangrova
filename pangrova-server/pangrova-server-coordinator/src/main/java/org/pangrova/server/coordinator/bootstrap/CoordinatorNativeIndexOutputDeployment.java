package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.scheduler.placement.NativeIndexWorkerPlacement.Enrollment;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Local deployment pins exact writer processes; scheduling still requires the original live registration. */
record CoordinatorNativeIndexOutputDeployment(VerifiedRole proof, NativeIndexOutputConfiguration geometry,
        Set<Enrollment> enrolledWriters) {
    private static final int MAX_WRITERS = 64;

    record Writer(String workerId, WorkerExecutionIdentity executionIdentity) {}

    record Settings(NativeIndexDeploymentInputs.OutputSettings output, List<Writer> writers) {}

    CoordinatorNativeIndexOutputDeployment {
        proof.requireNativeIndexOutput(geometry.sha256());
        enrolledWriters = Set.copyOf(enrolledWriters);
        if (enrolledWriters.isEmpty() || enrolledWriters.size() > MAX_WRITERS
                || enrolledWriters.stream().map(Enrollment::workerId).distinct().count() != enrolledWriters.size()
                || enrolledWriters.stream().anyMatch(worker ->
                        !proof.observedArtifacts().inventorySha256().equals(worker.inventorySha256()))) {
            throw new IllegalArgumentException("Native index output requires a bounded exact enrolled Writer roster");
        }
    }

    static Optional<CoordinatorNativeIndexOutputDeployment> load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--native-index-output-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--native-index-output-release");
        var settings = VerifiedRoleDeployment.argument(args, "--native-index-output-settings");
        if (key.isEmpty() && release.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || release.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Native index output requires three explicit deployment paths");
        }
        var verified = VerifiedRoleDeployment.verifiedNativeIndexOutput(
                key.orElseThrow(), release.orElseThrow(), coordinator, Optional.empty());
        var input = NativeIndexDeploymentInputs.readTypedSettings(settings.orElseThrow(), Settings.class);
        String inventory = verified.observedArtifacts().inventorySha256();
        var roster = input.writers().stream()
                .map(writer -> new Enrollment(writer.workerId(), writer.executionIdentity(), inventory))
                .collect(Collectors.toUnmodifiableSet());
        if (roster.size() != input.writers().size()) {
            throw new IllegalArgumentException("Native index output repeats a configured Writer");
        }
        return Optional.of(new CoordinatorNativeIndexOutputDeployment(verified, input.output().geometry(), roster));
    }
}
