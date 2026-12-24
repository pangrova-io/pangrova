package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;

/** Independent original generated-value BUILD contract checked before any Worker-local provider credentials. */
public final class NativeGeneratedValueWriteTaskContract {
    private NativeGeneratedValueWriteTaskContract() {}

    /** Validate the authenticated original task and return the exact canonical admission digest. */
    public static Accepted requireOriginal(TaskRequest request, String tenant, WorkerExecutionIdentity worker,
            ArtifactStorageAuthority authority, long writeBytes) {
        CanonicalTaskRequests.validateForAdmission(request);
        Objects.requireNonNull(authority);
        if (request.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_BUILD
                || !Objects.requireNonNull(worker).toProto().equals(request.getAttempt().getWorkerExecutionIdentity())
                || tenant == null || !tenant.equals(request.getSecurity().getTenantId())
                || request.getSecurity().getPrincipal().isBlank() || request.getExecutionOptions().hasWrite()
                || !request.hasResourceGrant() || writeBytes <= 0) {
            throw invalid();
        }
        var outputs = request.getOperatorBindingsList().stream().filter(OperatorBinding::hasOutputArtifact).toList();
        if (outputs.size() != 1) throw invalid();
        var operator = outputs.get(0);
        var output = operator.getOutputArtifact();
        if (operator.hasModel()
                || !operator.getCapability().equals(BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef())
                || !authority.equals(output.getStorageAuthority())
                || output.getPublicationFencingToken() != request.getAttempt().getFencingToken()
                || operator.getResources().getObjectStoreWriteBytes() != writeBytes
                || request.getResourceGrant().getObjectStoreWriteBytes() != writeBytes
                || request.getSplitsList().stream().anyMatch(split -> split.hasCatalog()
                        && split.getCatalog().equals(authority.getCatalog()))) {
            throw invalid();
        }
        GeneratedValueOutputStorageContract.requireOriginalBinding(tenant, output,
                request.getSecurity().getTenantId(), output);
        return new Accepted(output, ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(request)));
    }

    public record Accepted(ArtifactWriteBinding output, ByteString taskSha256) {}

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Generated remote write differs from its independently qualified task");
    }
}
