package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.catalog.NativeIndexWriteTaskContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.QualifiedNativeIndexOutput;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.Objects;
import java.util.Optional;

/** Worker host installs only after independent deployment and registered inventory qualification. */
@Internal
public final class NativeIndexWriteQualification {
    private final CurrentOwner owner;
    private final OriginalOutputResolver resolver;

    public NativeIndexWriteQualification(CurrentOwner owner, OriginalOutputResolver resolver) {
        this.owner = Objects.requireNonNull(owner);
        this.resolver = Objects.requireNonNull(resolver);
    }

    @FunctionalInterface
    public interface OriginalOutputResolver {
        /** Resolve from Worker-local verified deployment and original admitted job, not from request authority. */
        OriginalOutput requireOriginal(TaskRequest authenticatedTask);
    }

    public record OriginalOutput(String tenant, ArtifactStorageAuthority authority, long readBytes, long writeBytes) {
        public OriginalOutput {
            authority = authority.toBuilder().build();
        }

        @Override
        public ArtifactStorageAuthority authority() {
            return authority.toBuilder().build();
        }
    }

    /** Identify an index BUILD without changing dispatch for other artifact types. */
    public static boolean containsIndexWrite(TaskRequest request) {
        return request.getTaskKind() == TaskKind.TASK_KIND_BACKGROUND_BUILD
                && request.getOperatorBindingsList().stream().anyMatch(binding -> binding.hasOutputArtifact()
                        && (binding.getOutputArtifact().getArtifactType().equals("VECTOR_INDEX")
                        || binding.getOutputArtifact().getArtifactType().equals("TEXT_INDEX")));
    }

    /** Bind the original temporary storage loan to the admitted current BUILD task. */
    public TaskRequest prepare(TaskRequest request, WorkerCatalogRuntime catalogs) {
        CanonicalTaskRequests.validateForAdmission(request);
        requireCurrent(request);
        Objects.requireNonNull(catalogs, "Native index requires its original Worker catalog");
        var original = Objects.requireNonNull(resolver.requireOriginal(request), "No verified Native index output");
        var authority = original.authority();
        var accepted = NativeIndexWriteTaskContract.requireOriginal(request, original.tenant(),
                owner.workerExecutionIdentity(), authority, original.readBytes(), original.writeBytes());
        try (var lease = catalogs.leaseNativeIndexOutput(authority, request.getSecurity())) {
            var storage = lease.storageBinding().toBuilder().setQualifiedNativeIndexOutput(
                    QualifiedNativeIndexOutput.newBuilder().setTaskSha256(accepted.originalTaskSha256())
                            .setScopeSha256(authority.getExactRevisionScopeSha256())
                            .setObjectStoreReadBytes(original.readBytes())
                            .setObjectStoreWriteBytes(original.writeBytes()))
                    .build();
            var result = WorkerNativeStorageTasks.prepare(request, catalogs, Optional.of(storage));
            requireCurrent(request);
            return result;
        }
    }

    private void requireCurrent(TaskRequest request) {
        var attempt = request.getAttempt();
        if (!owner.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())
                || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Native index task no longer belongs to this Worker");
        }
        owner.verifyCurrentOwner(attempt);
    }
}
