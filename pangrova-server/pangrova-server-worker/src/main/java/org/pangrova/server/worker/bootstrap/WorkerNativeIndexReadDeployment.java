package org.pangrova.server.worker.bootstrap;

import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs.NativeIndexReadEnrollment;

import java.io.IOException;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Enables one separate Native index read role during packaged Worker startup, never on a query request. */
final class WorkerNativeIndexReadDeployment {
    private WorkerNativeIndexReadDeployment() {}

    static Optional<NativeIndexReadEnrollment> load(String[] args, String workerId)
            throws GeneralSecurityException, IOException, URISyntaxException {
        var key = VerifiedRoleDeployment.argument(args, "--native-index-read-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--native-index-read-release");
        var coordinator = VerifiedRoleDeployment.argument(args, "--native-index-read-coordinator-artifact");
        var settings = VerifiedRoleDeployment.argument(args, "--native-index-read-settings");
        if (key.isEmpty() && manifest.isEmpty() && coordinator.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || coordinator.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Native index read requires four explicit deployment paths");
        }
        var evidence = VerifiedRoleDeployment.verifiedNativeIndexRead(key.orElseThrow(), manifest.orElseThrow(),
                coordinator.orElseThrow(), VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class));
        var input = NativeIndexDeploymentInputs.readSettings(settings.orElseThrow());
        var secrets = SecretResolverRegistry.discover(WorkerNativeIndexReadDeployment.class.getClassLoader());
        var reader = new TrustedNativeIndexWorkerRead(evidence, workerId, input.geometry(), input.credentialRef(),
                reference -> NativeIndexDeploymentInputs.resolve(secrets, input.tenant(), reference));
        return Optional.of(new NativeIndexReadEnrollment(
                workerId, evidence.observedArtifacts().inventorySha256(), reader::requireOriginal));
    }
}
