package org.pangrova.server.worker.bootstrap;

import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.server.bootstrap.GeneratedValuesReadConfiguration;
import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs.GeneratedValuesReadEnrollment;
import org.pangrova.worker.catalog.NativeGeneratedValuesReadQualification;
import org.pangrova.worker.catalog.NativeGeneratedValuesReadQualification.OriginalRead;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/** Independently signed ordinary generated reader startup; no private input proof or write grant. */
final class WorkerGeneratedValuesReadDeployment {
    private WorkerGeneratedValuesReadDeployment() {}

    static Optional<GeneratedValuesReadEnrollment> load(String[] args, String workerId)
            throws IOException, GeneralSecurityException, URISyntaxException {
        var key = VerifiedRoleDeployment.argument(args, "--generated-values-read-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--generated-values-read-release");
        var coordinator = VerifiedRoleDeployment.argument(args, "--generated-values-read-coordinator-artifact");
        var settings = VerifiedRoleDeployment.argument(args, "--generated-values-read-settings");
        if (key.isEmpty() && release.isEmpty() && coordinator.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || release.isEmpty() || coordinator.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Generated values read requires four explicit deployment paths");
        }
        var proof = VerifiedRoleDeployment.verifiedGeneratedValuesRead(
                key.orElseThrow(), release.orElseThrow(), coordinator.orElseThrow(),
                Optional.of(VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class)));
        var config = GeneratedValuesReadConfiguration.read(settings.orElseThrow());
        var secrets = SecretResolverRegistry.discover(WorkerGeneratedValuesReadDeployment.class.getClassLoader());
        return Optional.of(enrollment(workerId, proof, config,
                () -> NativeIndexDeploymentInputs.resolve(secrets, config.tenant(), config.credentialRef())));
    }

    static GeneratedValuesReadEnrollment enrollment(String workerId, VerifiedRole proof,
            GeneratedValuesReadConfiguration config, Supplier<Map<String, String>> credentials) {
        if (!workerId.equals(config.workerId())) throw mismatch();
        proof.requireGeneratedValuesRead(config.sha256());
        return new GeneratedValuesReadEnrollment(workerId, proof.observedArtifacts().inventorySha256(),
                (task, node) -> requireOriginal(config, task, node, credentials));
    }

    static OriginalRead requireOriginal(GeneratedValuesReadConfiguration config, TaskRequest task,
            String node, Supplier<Map<String, String>> credentials) {
        var operators = task.getOperatorBindingsList().stream().filter(op -> op.getPlanNodeId().equals(node)).toList();
        if (!config.tenant().equals(task.getSecurity().getTenantId()) || operators.size() != 1
                || operators.get(0).getArtifactsCount() != 1) throw mismatch();
        var artifact = operators.get(0).getArtifacts(0);
        var authority = config.authorityFor(artifact.getArtifactId(), artifact.getGeneration());
        if (!artifact.hasOriginalGeneratedValuesStorage()
                || !authority.equals(artifact.getOriginalGeneratedValuesStorage())) {
            throw mismatch();
        }
        return new OriginalRead(config.tenant(), authority, config.maximumReadBytes(),
                () -> NativeGeneratedValuesReadQualification.readOnlyBinding(
                        config.tenant(), config.catalog(), config.root(),
                        config.location(credentials.get()).profile()));
    }

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException("Generated reader differs from the independent original signed role");
    }
}
