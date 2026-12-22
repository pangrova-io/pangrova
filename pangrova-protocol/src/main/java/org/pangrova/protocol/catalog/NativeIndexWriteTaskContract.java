package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.storage.NativeIndexOutputStorageContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;

/** Verifies agreement with the original qualified build task before any Worker-local credentials are added. */
public final class NativeIndexWriteTaskContract {
    private NativeIndexWriteTaskContract() {}

    /** Checks the original fenced BUILD and returns its immutable admission proof. */
    public static Accepted requireOriginal(TaskRequest request, String tenant,
            WorkerExecutionIdentity registeredWorker, ArtifactStorageAuthority admittedOutput,
            long admittedReadBytes, long admittedWriteBytes) {
        Objects.requireNonNull(admittedOutput);
        var identity = Objects.requireNonNull(registeredWorker).toProto();
        if (request.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_BUILD
                || request.getWorkerLocalStorageBindingsCount() != 0 || request.hasWorkerLocalCopyInput()
                || !request.getUnknownFields().asMap().isEmpty()
                || !request.hasAttempt() || !identity.equals(request.getAttempt().getWorkerExecutionIdentity())
                || request.getAttempt().getQueryOrJobId().isBlank() || request.getAttempt().getFencingToken() <= 0
                || !request.hasSecurity() || !request.getSecurity().getTenantId().equals(tenant)
                || request.getSecurity().getPrincipal().isBlank() || request.getExecutionOptions().hasWrite()
                || !request.hasResourceGrant() || request.getResourceGrant().getGrantId().isBlank()
                || admittedReadBytes <= 0 || admittedWriteBytes <= 0) {
            throw mismatch();
        }
        var outputs = request.getOperatorBindingsList().stream().filter(OperatorBinding::hasOutputArtifact)
                .toList();
        if (outputs.size() != 1) throw mismatch();
        var operator = outputs.get(0);
        var output = operator.getOutputArtifact();
        var resources = operator.getResources();
        var grant = request.getResourceGrant();
        if (operator.hasModel() || !output.getStorageAuthority().equals(admittedOutput)
                || output.getPublicationFencingToken() != request.getAttempt().getFencingToken()
                || resources.getObjectStoreReadBytes() != admittedReadBytes
                || resources.getObjectStoreWriteBytes() != admittedWriteBytes
                || grant.getObjectStoreReadBytes() != admittedReadBytes
                || grant.getObjectStoreWriteBytes() != admittedWriteBytes) {
            throw mismatch();
        }
        NativeIndexOutputStorageContract.requireOriginalBinding(tenant, output,
                request.getSecurity().getTenantId(), output);
        return new Accepted(output, ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(request)));
    }

    public record Accepted(ArtifactWriteBinding output, ByteString originalTaskSha256) {}

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException(
                "Native index write requires the original qualified Worker task and budget");
    }
}
