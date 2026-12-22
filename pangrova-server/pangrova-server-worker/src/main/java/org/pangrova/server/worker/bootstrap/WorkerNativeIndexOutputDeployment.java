package org.pangrova.server.worker.bootstrap;

import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs.NativeIndexWriteEnrollment;

import java.io.IOException;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** One packaged enrollment for the exact original Native index output, never for serving or retirement. */
final class WorkerNativeIndexOutputDeployment {
    private WorkerNativeIndexOutputDeployment() {}

    static Optional<NativeIndexWriteEnrollment> load(String[] args, String workerId)
            throws GeneralSecurityException, IOException, URISyntaxException {
        var key = VerifiedRoleDeployment.argument(args, "--native-index-output-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--native-index-output-release");
        var coordinator = VerifiedRoleDeployment.argument(args, "--native-index-output-coordinator-artifact");
        var settings = VerifiedRoleDeployment.argument(args, "--native-index-output-settings");
        if (key.isEmpty() && manifest.isEmpty() && coordinator.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || coordinator.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Native index output requires four explicit deployment paths");
        }
        var release = VerifiedRoleDeployment.verifiedNativeIndexOutput(
                key.orElseThrow(), manifest.orElseThrow(), coordinator.orElseThrow(),
                Optional.of(VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class)));
        var configuration = NativeIndexDeploymentInputs.readOutputSettings(settings.orElseThrow()).geometry();
        return Optional.of(enrollment(workerId, release, configuration));
    }

    static NativeIndexWriteEnrollment enrollment(
            String workerId, VerifiedRole release, NativeIndexOutputConfiguration configuration) {
        release.requireNativeIndexOutput(configuration.sha256());
        return new NativeIndexWriteEnrollment(workerId, release.observedArtifacts().inventorySha256(),
                new TrustedNativeIndexWorkerOutput(configuration)::requireOriginal);
    }
}
