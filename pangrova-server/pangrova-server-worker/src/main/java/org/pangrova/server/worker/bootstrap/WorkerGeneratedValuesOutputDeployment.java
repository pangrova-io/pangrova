package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.server.bootstrap.GeneratedValuesOutputConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs.GeneratedValuesWriteEnrollment;
import org.pangrova.worker.catalog.NativeGeneratedValueWriteQualification.OriginalOutput;

import java.io.IOException;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.util.Optional;

/** Independent signed Worker-only generated-value output enrollment; no unqualified fallback. */
final class WorkerGeneratedValuesOutputDeployment {
    private WorkerGeneratedValuesOutputDeployment() {}

    static Optional<GeneratedValuesWriteEnrollment> load(String[] args, String workerId)
            throws IOException, GeneralSecurityException, URISyntaxException {
        var key = VerifiedRoleDeployment.argument(args, "--generated-values-output-trust-key");
        var manifest = VerifiedRoleDeployment.argument(args, "--generated-values-output-release");
        var coordinator = VerifiedRoleDeployment.argument(args, "--generated-values-output-coordinator-artifact");
        var settings = VerifiedRoleDeployment.argument(args, "--generated-values-output-settings");
        if (key.isEmpty() && manifest.isEmpty() && coordinator.isEmpty() && settings.isEmpty()) return Optional.empty();
        if (key.isEmpty() || manifest.isEmpty() || coordinator.isEmpty() || settings.isEmpty()) {
            throw new IllegalArgumentException("Generated values output requires four explicit deployment paths");
        }
        var release = VerifiedRoleDeployment.verifiedGeneratedValuesOutput(
                key.orElseThrow(), manifest.orElseThrow(), coordinator.orElseThrow(),
                Optional.of(VerifiedRoleDeployment.runningArtifact(PangrovaWorkerMain.class)));
        return Optional.of(enrollment(workerId, release,
                GeneratedValuesOutputConfiguration.read(settings.orElseThrow())));
    }

    static GeneratedValuesWriteEnrollment enrollment(String workerId, VerifiedRole release,
            GeneratedValuesOutputConfiguration configuration) {
        if (!configuration.workerId().equals(workerId)) throw mismatch();
        release.requireGeneratedValuesOutput(configuration.sha256());
        return new GeneratedValuesWriteEnrollment(workerId, release.observedArtifacts().inventorySha256(),
                task -> requireOriginal(configuration, task));
    }

    static OriginalOutput requireOriginal(GeneratedValuesOutputConfiguration configuration, TaskRequest task) {
        var outputs = task.getOperatorBindingsList().stream().filter(OperatorBinding::hasOutputArtifact).toList();
        String tenant = task.getSecurity().getTenantId();
        if (!configuration.tenant().equals(tenant) || outputs.size() != 1) throw mismatch();
        var output = outputs.get(0).getOutputArtifact();
        var authority = configuration.authorityFor(output.getArtifactId(), output.getGeneration());
        String scope = Sha256Digests.sha256Hex(tenant).substring(0, 32);
        String job = "generated-values-build:tenant-" + scope + ":" + output.getArtifactId()
                + ":generation:" + output.getGeneration();
        if (!authority.getRootUri().equals(output.getStagingUri())
                || !authority.equals(output.getStorageAuthority())
                || !new GenerationJobKey(tenant, job).executionId().equals(task.getAttempt().getQueryOrJobId())) {
            throw mismatch();
        }
        return new OriginalOutput(tenant, authority, configuration.writeBytes());
    }

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException("Generated output differs from its independent original job and root");
    }
}
