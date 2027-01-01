package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.task.admission.GeneratedInputWitnessReadRole;
import org.pangrova.server.bootstrap.GeneratedInputWitnessDeployment;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Explicit original independent signed local witness Worker enrollment on the running Coordinator. */
final class CoordinatorGeneratedInputWitnessDeployment {
    private CoordinatorGeneratedInputWitnessDeployment() {}

    static Optional<GeneratedInputWitnessReadRole> load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--generated-input-witness-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--generated-input-witness-release");
        var settings = VerifiedRoleDeployment.argument(args, "--generated-input-witness-settings");
        if (key.isEmpty() && release.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || release.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException(
                    "Generated witness Coordinator requires three explicit deployment paths");
        }
        return Optional.of(GeneratedInputWitnessDeployment.role(
                VerifiedRoleDeployment.verifiedGeneratedInputWitnessReadAtCoordinator(
                        key.orElseThrow(), release.orElseThrow(), coordinator),
                GeneratedInputWitnessDeployment.settings(settings.orElseThrow())));
    }
}
