package org.pangrova.worker.catalog;

import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.NativeGeneratedValuesReadTaskContract;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.QualifiedGeneratedValuesRead;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.task.admission.WorkerAdmissionFences.CurrentOwner;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Objects;
import java.util.function.Supplier;

/** Separately enrolled ordinary generated-value reader; never a private held-input proof or index role. */
public final class NativeGeneratedValuesReadQualification {
    private final CurrentOwner owner;
    private final OriginalReadResolver resolver;

    public NativeGeneratedValuesReadQualification(CurrentOwner owner, OriginalReadResolver resolver) {
        this.owner = Objects.requireNonNull(owner);
        this.resolver = Objects.requireNonNull(resolver);
    }

    @FunctionalInterface
    public interface OriginalReadResolver {
        OriginalRead requireOriginal(TaskRequest task, String planNodeId);
    }

    public record OriginalRead(String tenant, ArtifactStorageAuthority authority, long maximumBytes,
            Supplier<ObjectStoreExecutionBinding> readOnlyStorage) {
        public OriginalRead {
            authority = Objects.requireNonNull(authority).toBuilder().build();
        }

        @Override
        public ArtifactStorageAuthority authority() {
            return authority.toBuilder().build();
        }
    }

    public static boolean containsGeneratedRead(TaskRequest request) {
        return request.getOperatorBindingsList().stream().flatMap(binding -> binding.getArtifactsList().stream())
                .anyMatch(ArtifactBinding::hasOriginalGeneratedValuesStorage);
    }

    /** Append the independent role after the source owner; credential routes cannot be shared. */
    public TaskRequest appendTo(TaskRequest original, TaskRequest prepared) {
        requireCurrent(original);
        var withoutLocal = prepared.toBuilder().clearWorkerLocalStorageBindings().clearWorkerLocalCopyInput()
                .clearWorkerLocalRetainedFile().clearWorkerLocalGeneratedInputWitnessRead().build();
        if (!withoutLocal.equals(original)) {
            throw new SecurityException("Generated read cannot append to a different original task");
        }
        var budget = new NativeGeneratedValuesReadTaskContract.TaskReadBudget();
        var reads = new ArrayList<PreparedRead>();
        for (var operator : original.getOperatorBindingsList()) {
            if (operator.getArtifactsList().stream().noneMatch(ArtifactBinding::hasOriginalGeneratedValuesStorage)) {
                continue;
            }
            String node = operator.getPlanNodeId();
            var admitted = Objects.requireNonNull(resolver.requireOriginal(original, node));
            var marker = NativeGeneratedValuesReadTaskContract.requireOriginal(original, admitted.tenant(),
                    node, owner.workerExecutionIdentity(), admitted.authority(), admitted.maximumBytes(), budget);
            reads.add(new PreparedRead(admitted, marker));
        }
        // The complete original remote task role must fit before resolving any provider credentials.
        var bindings = new LinkedHashMap<CatalogExecutionBinding, ObjectStoreExecutionBinding>();
        for (var read : reads) {
            requireCurrent(original);
            var admitted = read.admitted();
            var storage = Objects.requireNonNull(admitted.readOnlyStorage().get());
            WorkerStorageRevisionScope.requireVersionedArtifactOutput(admitted.tenant(), admitted.authority(), storage);
            var previous = bindings.get(storage.getCatalog());
            if (previous != null
                    && !previous.toBuilder().clearQualifiedGeneratedValuesReads().build().equals(storage)) {
                throw new SecurityException("Generated read scopes disagree on the independent catalog route");
            }
            var existing = previous == null ? storage : previous;
            bindings.put(storage.getCatalog(), existing.toBuilder()
                    .addQualifiedGeneratedValuesReads(read.marker()).build());
        }
        if (bindings.isEmpty() || prepared.getWorkerLocalStorageBindingsList().stream()
                .anyMatch(binding -> bindings.containsKey(binding.getCatalog()))) {
            throw new SecurityException("Generated reads cannot share ordinary or output-role credential routes");
        }
        requireCurrent(original);
        return prepared.toBuilder().addAllWorkerLocalStorageBindings(bindings.values()).build();
    }

    private record PreparedRead(OriginalRead admitted, QualifiedGeneratedValuesRead marker) {}

    /** Pure role-neutral projection of the independently supplied provider profile. */
    public static ObjectStoreExecutionBinding readOnlyBinding(String tenant, CatalogExecutionBinding catalog,
            String warehouse, StorageProfile profile) {
        return VersionedArtifactReadStorage.readOnlyBinding(tenant, catalog, warehouse, profile);
    }

    private void requireCurrent(TaskRequest request) {
        if (!owner.workerExecutionIdentity().toProto().equals(request.getAttempt().getWorkerExecutionIdentity())
                || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Generated value read no longer belongs to this Worker");
        }
        owner.verifyCurrentOwner(request.getAttempt());
    }
}
