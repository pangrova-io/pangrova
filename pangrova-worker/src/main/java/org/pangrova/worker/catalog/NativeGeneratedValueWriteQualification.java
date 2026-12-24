package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.catalog.NativeGeneratedValueWriteTaskContract;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.QualifiedGeneratedValueOutput;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.Objects;
import java.util.Optional;

/** Only the independently enrolled generated value storage owner may inject the temporary private JNI scope. */
@Internal
public final class NativeGeneratedValueWriteQualification {
    private final CurrentOwner owner;
    private final OriginalOutputResolver resolver;

    public NativeGeneratedValueWriteQualification(CurrentOwner owner, OriginalOutputResolver resolver) {
        this.owner = Objects.requireNonNull(owner);
        this.resolver = Objects.requireNonNull(resolver);
    }

    @FunctionalInterface
    public interface OriginalOutputResolver {
        OriginalOutput requireOriginal(TaskRequest authenticatedTask);
    }

    public record OriginalOutput(String tenant, ArtifactStorageAuthority authority, long writeBytes) {
        public OriginalOutput {
            authority = Objects.requireNonNull(authority).toBuilder().build();
        }

        @Override
        public ArtifactStorageAuthority authority() {
            return authority.toBuilder().build();
        }
    }

    /** Local generations retain their original path; versioned output always requires this owner. */
    public static boolean containsVersionedWrite(TaskRequest request) {
        return request.getOperatorBindingsList().stream().anyMatch(binding -> binding.hasOutputArtifact()
                && "GENERATED_COLUMN_VALUES".equals(binding.getOutputArtifact().getArtifactType())
                && (GeneratedValueOutputStorageContract.requiresVersionedOutput(binding.getOutputArtifact())
                    || GeneratedValueOutputStorageContract.requiresVersionedStorageLocation(
                            binding.getOutputArtifact().getStagingUri())));
    }

    /** Inject an independently resolved local role only after checking the current exact task owner. */
    public TaskRequest prepare(TaskRequest request, WorkerCatalogRuntime catalogs) {
        CanonicalTaskRequests.validateForAdmission(request);
        requireCurrent(request);
        Objects.requireNonNull(catalogs, "Generated output requires its original Worker catalog");
        var original = Objects.requireNonNull(resolver.requireOriginal(request));
        var authority = original.authority();
        var accepted = NativeGeneratedValueWriteTaskContract.requireOriginal(request, original.tenant(),
                owner.workerExecutionIdentity(), authority, original.writeBytes());
        try (var lease = catalogs.leaseGeneratedValueOutput(authority, request.getSecurity())) {
            var storage = lease.storageBinding().toBuilder().setQualifiedGeneratedValueOutput(
                    QualifiedGeneratedValueOutput.newBuilder().setTaskSha256(accepted.taskSha256())
                            .setScopeSha256(authority.getExactRevisionScopeSha256())
                            .setObjectStoreWriteBytes(original.writeBytes())).build();
            var result = WorkerNativeStorageTasks.prepare(request, catalogs, Optional.of(storage));
            requireCurrent(request);
            return result;
        }
    }

    private void requireCurrent(TaskRequest request) {
        var attempt = request.getAttempt();
        if (!owner.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())
                || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Generated output no longer belongs to this Worker");
        }
        owner.verifyCurrentOwner(attempt);
    }
}
