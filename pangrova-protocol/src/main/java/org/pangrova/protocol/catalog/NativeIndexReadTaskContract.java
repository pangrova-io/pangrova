package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.QualifiedNativeIndexRead;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;

/** Binds a verified independent read grant to the exact published-index task, never to write privileges. */
@Internal
public final class NativeIndexReadTaskContract {
    private NativeIndexReadTaskContract() {}

    /** Checks the exact indexed read and emits only its Worker-local binding marker. */
    public static QualifiedNativeIndexRead requireOriginal(TaskRequest request, String tenant, String planNodeId,
            WorkerExecutionIdentity registeredWorker, ArtifactStorageAuthority admittedStorage, long readBytes) {
        CanonicalTaskRequests.validateForAdmission(request);
        Objects.requireNonNull(admittedStorage);
        if (tenant == null || tenant.isBlank() || planNodeId == null || planNodeId.isBlank()
                || (request.getTaskKind() != TaskKind.TASK_KIND_READ
                        && request.getTaskKind() != TaskKind.TASK_KIND_SHUFFLE_READ
                        && request.getTaskKind() != TaskKind.TASK_KIND_SHUFFLE_WRITE)
                || request.getWorkerLocalStorageBindingsCount() != 0 || request.hasWorkerLocalCopyInput()
                || !request.hasAttempt() || !registeredWorker.toProto()
                        .equals(request.getAttempt().getWorkerExecutionIdentity())
                || request.getAttempt().getFencingToken() <= 0 || !request.hasSecurity()
                || !request.getSecurity().getTenantId().equals(tenant)
                || request.getSecurity().getPrincipal().isBlank() || request.getExecutionOptions().hasWrite()
                || !request.hasResourceGrant() || request.getResourceGrant().getGrantId().isBlank()
                || readBytes <= 0 || readBytes > request.getResourceGrant().getObjectStoreReadBytes()
                || admittedStorage.getExactRevisionScopeSha256().size() != 32
                || ArtifactStorageAuthorityContract.qualifiedVersionProvider(admittedStorage).isEmpty()
                || request.getSplitsList().stream().anyMatch(split ->
                        split.hasCatalog() && split.getCatalog().equals(admittedStorage.getCatalog()))) {
            throw mismatch();
        }
        var operators = request.getOperatorBindingsList().stream()
                .filter(operator -> operator.getPlanNodeId().equals(planNodeId)).toList();
        if (operators.size() != 1) throw mismatch();
        var operator = operators.get(0);
        if (operator.hasModel() || operator.hasOutputArtifact() || operator.getArtifactsCount() != 1
                || operator.getResources().getObjectStoreWriteBytes() != 0
                || operator.getResources().getObjectStoreReadBytes() != readBytes) {
            throw mismatch();
        }
        var artifact = operator.getArtifacts(0);
        if (!artifact.hasOriginalIndexStorage() || !artifact.getOriginalIndexStorage().equals(admittedStorage)
                || artifact.getSplitObjectsCount() == 0
                || (!artifact.getArtifactType().equals("TEXT_INDEX")
                        && !artifact.getArtifactType().equals("VECTOR_INDEX"))) {
            throw mismatch();
        }
        PublishedGenerationBindingChecksum.verify(artifact);
        if (artifact.getSplitObjectsList().stream().anyMatch(object ->
                ArtifactStorageAuthorityContract.requireQualifiedTypedRevision(admittedStorage, object).isEmpty())) {
            throw mismatch();
        }
        return QualifiedNativeIndexRead.newBuilder().setPlanNodeId(planNodeId)
                .setTaskSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(request)))
                .setScopeSha256(admittedStorage.getExactRevisionScopeSha256())
                .setObjectStoreReadBytes(readBytes).build();
    }

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException("Native index read requires its original qualified Worker task and budget");
    }
}
