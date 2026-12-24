package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.catalog.NativeIndexReadTaskContract;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.LinkedHashMap;
import java.util.Objects;
import java.util.function.Supplier;

/** Emits local read receipts only for an independently admitted, still-current Worker task. */
@Internal
public final class NativeIndexReadQualification {
    private final CurrentOwner owner;
    private final OriginalReadResolver resolver;

    public NativeIndexReadQualification(CurrentOwner owner, OriginalReadResolver resolver) {
        this.owner = Objects.requireNonNull(owner);
        this.resolver = Objects.requireNonNull(resolver);
    }

    @FunctionalInterface
    public interface OriginalReadResolver {
        /** Resolve the exact scope and read-only provider credential from verified local deployment. */
        OriginalRead requireOriginal(TaskRequest authenticatedTask, String planNodeId);
    }

    public record OriginalRead(String tenant, ArtifactStorageAuthority authority,
            long readBytes, Supplier<ObjectStoreExecutionBinding> readOnlyStorage) {
        public OriginalRead {
            authority = authority.toBuilder().build();
        }

        @Override
        public ArtifactStorageAuthority authority() {
            return authority.toBuilder().build();
        }
    }

    public static boolean containsIndexRead(TaskRequest request) {
        return request.getOperatorBindingsList().stream().flatMap(binding -> binding.getArtifactsList().stream())
                .anyMatch(ArtifactBinding::hasOriginalIndexStorage);
    }

    /** Install checked operation-local routes on the current admitted read. */
    public TaskRequest prepare(TaskRequest request, WorkerCatalogRuntime catalogs) {
        CanonicalTaskRequests.validateForAdmission(request);
        requireCurrent(request);
        var local = WorkerNativeStorageTasks.prepare(request, catalogs).toBuilder();
        var bindings = new LinkedHashMap<CatalogExecutionBinding, ObjectStoreExecutionBinding>();
        for (var operator : request.getOperatorBindingsList()) {
            if (operator.getArtifactsList().stream().noneMatch(ArtifactBinding::hasOriginalIndexStorage)) continue;
            addRead(request, operator, bindings);
        }
        if (bindings.isEmpty() || local.getWorkerLocalStorageBindingsList().stream()
                .anyMatch(binding -> bindings.containsKey(binding.getCatalog()))) {
            throw new SecurityException("Native index read cannot share ordinary source storage");
        }
        requireCurrent(request);
        return local.addAllWorkerLocalStorageBindings(bindings.values()).build();
    }

    private void addRead(TaskRequest request, OperatorBinding operator,
            LinkedHashMap<CatalogExecutionBinding, ObjectStoreExecutionBinding> bindings) {
        String node = operator.getPlanNodeId();
        var original = Objects.requireNonNull(resolver.requireOriginal(request, node), "No verified Native index read");
        var authority = original.authority();
        var accepted = NativeIndexReadTaskContract.requireOriginal(request, original.tenant(),
                node, owner.workerExecutionIdentity(), authority, original.readBytes());
        requireCurrent(request);
        var storage = Objects.requireNonNull(original.readOnlyStorage().get());
        WorkerStorageRevisionScope.requireNativeIndexStorage(original.tenant(), authority, storage);
        var previous = bindings.get(storage.getCatalog());
        if (previous != null && !previous.toBuilder().clearQualifiedNativeIndexReads().build().equals(storage)) {
            throw new SecurityException("Index reads disagree on the Worker-local catalog route");
        }
        var combined = previous == null ? storage : previous;
        bindings.put(storage.getCatalog(), combined.toBuilder().addQualifiedNativeIndexReads(accepted).build());
    }

    /** Projects only an independently supplied read profile into the existing Worker-local protocol. */
    public static ObjectStoreExecutionBinding readOnlyBinding(String tenant, CatalogExecutionBinding catalog,
            String warehouse, StorageProfile profile) {
        return VersionedArtifactReadStorage.readOnlyBinding(tenant, catalog, warehouse, profile);
    }

    private void requireCurrent(TaskRequest request) {
        var attempt = request.getAttempt();
        if (!owner.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())
                || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Native index read no longer belongs to this Worker");
        }
        owner.verifyCurrentOwner(attempt);
    }
}
