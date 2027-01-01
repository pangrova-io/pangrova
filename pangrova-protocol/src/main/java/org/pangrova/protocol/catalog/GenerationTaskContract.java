package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

/** The generation job namespace is reserved for original, leased Worker pages. */
public final class GenerationTaskContract {
    public static final ByteString MARKER = ByteString.copyFrom(new byte[] {(byte) 0xff, 'G', 'E', 'N'});

    private GenerationTaskContract() {}

    public static boolean candidate(TaskRequest task) {
        return task.getAttempt().getQueryOrJobId().startsWith("artifact:")
                || task.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_BUILD
                || task.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT;
    }

    /** The full request, including this binding, is sealed at issue and authenticated by Meta. */
    public static ArtifactWriteBinding output(TaskRequest task) {
        var outputs = task.getOperatorBindingsList().stream().filter(binding -> binding.hasOutputArtifact()).toList();
        if (!task.getAttempt().getQueryOrJobId().matches("artifact:[0-9a-f]{64}")
                || task.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_BUILD
                        && task.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_EXPORT
                || outputs.size() != 1 || task.getAttempt().getFencingToken() <= 0
                || MaterializationTaskContract.isPrivateOutput(task) || RemoteShuffleAdmission.remote(task)) {
            throw new IllegalArgumentException("Expected one leased generation output");
        }
        var output = outputs.get(0).getOutputArtifact();
        if (output.getPublicationFencingToken() != task.getAttempt().getFencingToken()
                || output.getWorkUnitId().isBlank() || output.getGeneration().isBlank()
                || (task.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_EXPORT)
                        != output.getArtifactType().equals("TABULAR_EXPORT")) {
            throw new IllegalArgumentException("Generation output differs from the leased page");
        }
        return output;
    }
}
