package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.QualifiedGeneratedValuesRead;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** Original exact ordinary generated overlay read, not the private held proof or an index role. */
public final class NativeGeneratedValuesReadTaskContract {
    private static final Set<TaskKind> READ_KINDS = Set.of(TaskKind.TASK_KIND_READ, TaskKind.TASK_KIND_SHUFFLE_READ,
            TaskKind.TASK_KIND_SHUFFLE_WRITE, TaskKind.TASK_KIND_BACKGROUND_BUILD,
            TaskKind.TASK_KIND_BACKGROUND_EXPORT);

    private NativeGeneratedValuesReadTaskContract() {}

    /** Validate the original task, typed publication members, exact per-task extent and independent maximum. */
    public static QualifiedGeneratedValuesRead requireOriginal(TaskRequest request, String tenant, String planNodeId,
            WorkerExecutionIdentity worker, ArtifactStorageAuthority authority, long maximumBytes) {
        if (request.getOperatorBindingsList().stream().filter(binding -> binding.getArtifactsList().stream()
                .anyMatch(ArtifactBinding::hasOriginalGeneratedValuesStorage)).count() != 1) throw mismatch();
        return requireOriginal(request, tenant, planNodeId, worker, authority, maximumBytes, new TaskReadBudget());
    }

    /** One accumulator across all exact original remote overlay nodes of the same admitted task. */
    public static QualifiedGeneratedValuesRead requireOriginal(TaskRequest request, String tenant, String planNodeId,
            WorkerExecutionIdentity worker, ArtifactStorageAuthority authority, long maximumBytes,
            TaskReadBudget budget) {
        CanonicalTaskRequests.validateForAdmission(request);
        Objects.requireNonNull(authority);
        if (tenant == null || tenant.isBlank() || planNodeId == null || planNodeId.isBlank()
                || !READ_KINDS.contains(request.getTaskKind()) || request.getExecutionOptions().hasWrite()
                || !worker.toProto().equals(request.getAttempt().getWorkerExecutionIdentity())
                || request.getAttempt().getFencingToken() <= 0 || !tenant.equals(request.getSecurity().getTenantId())
                || request.getSecurity().getPrincipal().isBlank() || !request.hasResourceGrant()
                || request.getResourceGrant().getGrantId().isBlank() || maximumBytes <= 0
                || request.getSplitsList().stream().anyMatch(split -> split.hasCatalog()
                        && split.getCatalog().equals(authority.getCatalog()))) {
            throw mismatch();
        }
        var operators = request.getOperatorBindingsList().stream()
                .filter(operator -> operator.getPlanNodeId().equals(planNodeId)).toList();
        if (operators.size() != 1) throw mismatch();
        var operator = operators.get(0);
        if (operator.hasModel() || operator.hasOutputArtifact() || operator.getArtifactsCount() != 1
                || !matchesCapability(request.getTaskKind(), operator.getCapability())
                || operator.getResources().getObjectStoreWriteBytes() != 0) throw mismatch();
        var extent = budget.add(operator.getArtifacts(0), authority,
                Math.min(maximumBytes, request.getResourceGrant().getObjectStoreReadBytes()));
        if (extent.bytes() != operator.getResources().getObjectStoreReadBytes()
                || extent.rows() != operator.getResources().getFillKeys()
                || extent.bytes() > maximumBytes
                || extent.bytes() > request.getResourceGrant().getObjectStoreReadBytes()
                || extent.rows() > request.getResourceGrant().getFillKeys()) throw mismatch();
        return QualifiedGeneratedValuesRead.newBuilder().setPlanNodeId(planNodeId)
                .setTaskSha256(ByteString.copyFrom(CanonicalTaskAdmissionSeals.digest(request)))
                .setScopeSha256(authority.getExactRevisionScopeSha256())
                .setExactObjectReadBytes(extent.bytes()).build();
    }

    private static boolean matchesCapability(TaskKind kind, org.pangrova.protocol.v2.CapabilityRef capability) {
        if (kind == TaskKind.TASK_KIND_BACKGROUND_BUILD || kind == TaskKind.TASK_KIND_BACKGROUND_EXPORT) {
            return capability.equals(BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef());
        }
        return capability.equals(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef())
                || capability.equals(BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef());
    }

    /** Only materialized original publication pairs may determine this task's exact extent. */
    public static Extent extent(ArtifactBinding artifact, ArtifactStorageAuthority authority) {
        if (!"GENERATED_COLUMN_VALUES".equals(artifact.getArtifactType()) || artifact.hasOriginalIndexStorage()
                || !artifact.hasOriginalGeneratedValuesStorage()
                || !authority.equals(artifact.getOriginalGeneratedValuesStorage())
                || !artifact.getFormat().equals(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                || !artifact.getRowLocator().equals(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                || artifact.getSplitObjectsCount() <= 0) throw mismatch();
        PublishedGenerationBindingChecksum.verify(artifact);
        long rows = 0;
        long bytes = 0;
        for (var members : artifact.getSplitObjectsList().stream()
                .collect(Collectors.groupingBy(ArtifactObject::getSourceObjectId)).values()) {
            GeneratedValueOutputStorageContract.requirePublishedPair(authority, members);
            rows = Math.addExact(rows, members.get(0).getRowCount());
            for (var object : members) bytes = Math.addExact(bytes, object.getSizeBytes());
        }
        if (rows <= 0 || bytes <= 0) throw mismatch();
        return new Extent(rows, bytes);
    }

    /** Distinct versioned immutable objects simultaneously held by this task's original read role. */
    public static final class TaskReadBudget {
        private final Set<ReadObject> retained = new HashSet<>();
        private long bytes;
        private long maximum = Long.MAX_VALUE;

        /** Validate the original exact pair first, then charge the same physical cache identity only once. */
        public Extent add(ArtifactBinding artifact, ArtifactStorageAuthority authority, long maximumBytes) {
            if (maximumBytes <= 0) throw mismatch();
            var extent = extent(artifact, authority);
            maximum = Math.min(maximum, maximumBytes);
            for (var object : artifact.getSplitObjectsList()) {
                if (retained.add(new ReadObject(authority, object))) {
                    bytes = Math.addExact(bytes, object.getSizeBytes());
                }
            }
            if (bytes > maximum) throw mismatch();
            return extent;
        }
    }

    // The original versioned Worker cache also binds the complete exact authority and ArtifactObject.
    private record ReadObject(ArtifactStorageAuthority authority, ArtifactObject object) {}

    public record Extent(long rows, long bytes) {}

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException(
                "Generated values read differs from its original qualified task and extent");
    }
}
