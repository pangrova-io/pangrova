package org.pangrova.server.worker.bootstrap;

import org.pangrova.server.bootstrap.NativeIndexDeploymentInputs;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.server.bootstrap.NativeIndexOutputConfiguration;
import org.pangrova.worker.catalog.NativeIndexWriteQualification.OriginalOutput;

import java.util.Objects;

/** Reconstructs the one output for a journal-owned original task under the signed deployment root. */
final class TrustedNativeIndexWorkerOutput {
    private final NativeIndexOutputConfiguration configuration;

    TrustedNativeIndexWorkerOutput(NativeIndexOutputConfiguration configuration) {
        this.configuration = Objects.requireNonNull(configuration);
    }

    OriginalOutput requireOriginal(TaskRequest task) {
        var outputs = task.getOperatorBindingsList().stream().filter(OperatorBinding::hasOutputArtifact).toList();
        String tenant = task.getSecurity().getTenantId();
        if (!configuration.tenant().equals(tenant) || outputs.size() != 1) throw mismatch();
        var output = outputs.get(0).getOutputArtifact();
        String job = NativeIndexDeploymentInputs.requireOriginalJobId(
                configuration.root(), tenant, output.getArtifactId(), output.getGeneration(),
                output.getStagingUri());
        if (!new GenerationJobKey(tenant, job).executionId().equals(task.getAttempt().getQueryOrJobId())) {
            throw mismatch();
        }
        return new OriginalOutput(tenant, configuration.authorityFor(output.getStagingUri()),
                configuration.readBytes(), configuration.writeBytes());
    }

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException("Native index task differs from the original job and deployment root");
    }
}
