package org.pangrova.server.worker.bootstrap;

import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.server.bootstrap.GeneratedInputWitnessVersionedDeployment;
import org.pangrova.server.bootstrap.GeneratedValuesReadConfiguration;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs.GeneratedInputWitnessVersionedEnrollment;
import org.pangrova.worker.catalog.NativeGeneratedValuesReadQualification;

import java.io.IOException;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Independently signed private remote read startup, no ordinary storage role. */
final class WorkerGeneratedInputWitnessVersionedDeployment {
    private WorkerGeneratedInputWitnessVersionedDeployment() {}

    static Optional<GeneratedInputWitnessVersionedEnrollment> load(String[] args, String workerId)
            throws IOException, GeneralSecurityException, URISyntaxException {
        var key = VerifiedRoleDeployment.argument(args, "--generated-input-witness-remote-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--generated-input-witness-remote-release");
        var coordinator = VerifiedRoleDeployment.argument(
                args, "--generated-input-witness-remote-coordinator-artifact");
        var settings = VerifiedRoleDeployment.argument(args, "--generated-input-witness-remote-settings");
        if (key.isEmpty() && manifest.isEmpty() && coordinator.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || coordinator.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Versioned witness requires four explicit deployment paths");
        }
        var config = GeneratedValuesReadConfiguration.read(settings.orElseThrow());
        if (!workerId.equals(config.workerId())) throw new IllegalArgumentException("Wrong versioned witness Worker");
        var proof = VerifiedRoleDeployment.verifiedGeneratedInputWitnessVersionedRead(key.orElseThrow(),
                manifest.orElseThrow(), coordinator.orElseThrow(),
                Optional.of(VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class)));
        var role = GeneratedInputWitnessVersionedDeployment.role(proof, config);
        var secrets = SecretResolverRegistry.discover(
                WorkerGeneratedInputWitnessVersionedDeployment.class.getClassLoader());
        return Optional.of(new GeneratedInputWitnessVersionedEnrollment(role,
                () -> NativeGeneratedValuesReadQualification.readOnlyBinding(config.tenant(), config.catalog(),
                        config.root(), config.location(NativeIndexDeploymentInputs.resolve(
                                secrets, config.tenant(), config.credentialRef())).profile())));
    }
}
