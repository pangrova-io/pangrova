package org.pangrova.server.worker.bootstrap;

import org.pangrova.protocol.task.admission.GeneratedInputWitnessReadRole;
import org.pangrova.server.bootstrap.GeneratedInputWitnessDeployment;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Only the explicitly and independently signed local witness read enters packaged Worker startup. */
final class WorkerGeneratedInputWitnessDeployment {
    private WorkerGeneratedInputWitnessDeployment() {}

    static Optional<GeneratedInputWitnessReadRole> load(String[] args, String workerId)
            throws IOException, GeneralSecurityException, URISyntaxException {
        var key = VerifiedRoleDeployment.argument(args, "--generated-input-witness-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--generated-input-witness-release");
        var coordinator = VerifiedRoleDeployment.argument(args, "--generated-input-witness-coordinator-artifact");
        var settings = VerifiedRoleDeployment.argument(args, "--generated-input-witness-settings");
        if (key.isEmpty() && manifest.isEmpty() && coordinator.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || coordinator.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Generated witness read requires four explicit deployment paths");
        }
        var configured = GeneratedInputWitnessDeployment.settings(settings.orElseThrow());
        if (!configured.workerId().equals(workerId)) {
            throw new IllegalArgumentException("Generated witness read belongs to another Worker");
        }
        var release = VerifiedRoleDeployment.verifiedGeneratedInputWitnessRead(key.orElseThrow(),
                manifest.orElseThrow(), coordinator.orElseThrow(),
                VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class));
        return Optional.of(GeneratedInputWitnessDeployment.role(release, configured));
    }
}
