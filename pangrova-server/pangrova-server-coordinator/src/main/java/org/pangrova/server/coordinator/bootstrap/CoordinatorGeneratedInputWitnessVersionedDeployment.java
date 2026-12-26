package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.task.admission.GeneratedInputWitnessVersionedRole;
import org.pangrova.server.bootstrap.GeneratedInputWitnessVersionedDeployment;
import org.pangrova.server.bootstrap.GeneratedValuesReadConfiguration;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Coordinator observes the same independently signed private remote role, without credentials. */
final class CoordinatorGeneratedInputWitnessVersionedDeployment {
    private CoordinatorGeneratedInputWitnessVersionedDeployment() {}

    static Optional<GeneratedInputWitnessVersionedRole> load(String[] args, Path coordinator)
            throws IOException, GeneralSecurityException {
        var key = VerifiedRoleDeployment.argument(args, "--generated-input-witness-remote-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--generated-input-witness-remote-release");
        var settings = VerifiedRoleDeployment.argument(args, "--generated-input-witness-remote-settings");
        if (key.isEmpty() && manifest.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException(
                    "Versioned witness Coordinator requires three explicit deployment paths");
        }
        return Optional.of(GeneratedInputWitnessVersionedDeployment.role(
                VerifiedRoleDeployment.verifiedGeneratedInputWitnessVersionedRead(key.orElseThrow(),
                        manifest.orElseThrow(), coordinator, Optional.empty()),
                GeneratedValuesReadConfiguration.read(settings.orElseThrow())));
    }
}
