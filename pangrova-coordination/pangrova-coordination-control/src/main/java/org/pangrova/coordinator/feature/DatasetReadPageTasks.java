package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.execution.api.deadline.StageTaskDeadline;
import org.pangrova.execution.api.enums.TaskPurpose;
import org.pangrova.execution.api.stage.TaskStage;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.catalog.LanceOssSelectedPartitionContract;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.api.session.QuerySession;

import java.time.Instant;
import java.util.List;

/** Common physical page task construction under the existing exact read lease. */
final class DatasetReadPageTasks {
    private DatasetReadPageTasks() {}

    static SubmitTaskRequest wholeObject(QuerySession session, DatasetPhysicalSplitPlan.PreparedPage page,
            StageResourceGrant grant, ReadRequest lease, List<ResultColumnLogicalType> originalTypes, Instant now) {
        var split = page.member().file().descriptor();
        var revision = ExactSourceReadContract.require(split);
        return physicalPageTask(session, page.planBytes(), split, revision.sizeBytes(),
                grant, lease, originalTypes, now);
    }

    static SubmitTaskRequest nativePartition(QuerySession session, DatasetNativePartitionPlan.PreparedPage page,
            StageResourceGrant grant, ReadRequest lease, List<ResultColumnLogicalType> originalTypes, Instant now) {
        var split = page.split();
        var selected = NativeDatasetReadReceiptCodec.decodeOriginalSelection(split.getFileDetail().getScanPartition());
        long objectBytes = DatasetNativePartitionPlan.selectedObjectBytes(selected);
        if (objectBytes != page.exactObjectBytes() || 1 + selected.objects().size() != page.exactObjectCount()) {
            throw new IllegalArgumentException("Prepared partition budget differs from its selected receipt set");
        }
        var task = physicalPageTask(session, page.planBytes(), split, objectBytes, grant, lease, originalTypes, now);
        if (LanceOssSelectedPartitionContract.isCandidate(split)) {
            LanceOssSelectedPartitionContract.requirePage(task.taskRequest());
        }
        return task;
    }

    static SubmitTaskRequest vector(QuerySession session, DatasetVectorPhysicalManifest.Prepared page,
            StageResourceGrant grant, ReadRequest lease, List<ResultColumnLogicalType> originalTypes, Instant now) {
        if (page.split().getFileDetail().hasScanPartition()) {
            return nativePartition(session, new DatasetNativePartitionPlan.PreparedPage(
                    page.from(), page.planBytes(), page.split(), page.objectBytes(), page.objectCount()),
                    grant, lease, originalTypes, now);
        }
        var file = new DatasetPhysicalSplitPlan.QualifiedFile(page.split());
        if (page.objectCount() != 1 || page.objectBytes() != file.revision().sizeBytes()) {
            throw new IllegalArgumentException("Physical union object budget differs from its original receipt");
        }
        return wholeObject(session, new DatasetPhysicalSplitPlan.PreparedPage(
                new DatasetPhysicalSplitPlan.Member(page.from().memberId(), file), page.from(), page.planBytes()),
                grant, lease, originalTypes, now);
    }

    /** A retained history stage preserves the original result schema and protected plan, not a row locator. */
    static SubmitTaskRequest realtimeHistory(QuerySession session, byte[] plan, DataSplit split,
            String sourceManifestSha256, long objectBytes, StageResourceGrant grant, ReadRequest lease,
            List<ResultColumnLogicalType> originalTypes, Instant now) {
        if (!fitsPage(grant, objectBytes) || grant.getObjectStoreWriteBytes() != 0
                || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(sourceManifestSha256)
                || !split.hasFileDetail() || !split.getFileDetail().hasLanceRealtimeHistory()
                || lease.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || !lease.readId().equals(session.queryId()) || !lease.key().id().tenantId().equals(session.tenantId())
                || !lease.principal().equals(session.userIdentity().principal())) {
            throw new IllegalArgumentException("History stage differs from the original admitted read");
        }
        var request = TaskRequestFactory.buildLeafTaskRequest(new TaskRequestFactory.LeafTask(
                new StageExecutionContext.Live(session), new TaskRequestFactory.FrozenStagePlan(plan),
                new TaskStage(0, TaskPurpose.OUTPUT), 0, grant, List.of(), null, List.of(split),
                new StageTaskDeadline(lease.expiresAt().toEpochMilli(), now), TaskAttemptDescriptor.of(1, 0),
                List.of(), null, originalTypes));
        var canonical = request.taskRequest();
        return request.withBoundTask(canonical.toBuilder()
                .setSourceManifestSha256(com.google.protobuf.ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(sourceManifestSha256)))
                .setAttempt(canonical.getAttempt().toBuilder()
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(lease.ownerId())
                                .setOwnerIncarnation(lease.ownerIncarnation()).setFencingToken(lease.ownerFence())))
                .build());
    }

    /** The original Dataset snapshot gets one exact direct Binary Worker result and no other I/O grant. */
    static SubmitTaskRequest retainedBlob(QuerySession session, org.pangrova.protocol.v2.RetainedBlobReadDetail read,
            StageResourceGrant offered, ReadRequest lease, Instant now) {
        long required = read.getSelection().getObjectReadBudgetBytes();
        if (!fitsPage(offered, required) || offered.getNativeMemoryBytes() <= read.getRangeLength()
                || offered.getShuffleBufferBytes() <= read.getRangeLength()
                || lease.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || !lease.readId().equals(session.queryId()) || !lease.key().id().tenantId().equals(session.tenantId())
                || !lease.principal().equals(session.userIdentity().principal())) {
            throw new IllegalArgumentException("Retained Blob result differs from the original Dataset grant");
        }
        var grant = offered.toBuilder().setCpuSlots(1).setObjectStoreReadBytes(required).setObjectStoreWriteBytes(0)
                .setShuffleSendBytes(0).setShuffleReceiveBytes(0).build();
        var plan = org.pangrova.protocol.catalog.RetainedBlobReadContract.plan(read).toByteArray();
        var request = TaskRequestFactory.buildLeafTaskRequest(new TaskRequestFactory.LeafTask(
                new StageExecutionContext.Live(session), new TaskRequestFactory.FrozenStagePlan(plan),
                new TaskStage(0, TaskPurpose.OUTPUT), 0, grant, List.of(), null, List.of(),
                new StageTaskDeadline(lease.expiresAt().toEpochMilli(), now), TaskAttemptDescriptor.of(1, 0),
                List.of(), null, List.of()));
        var canonical = request.taskRequest();
        return request.withBoundTask(canonical.toBuilder().setAttempt(canonical.getAttempt().toBuilder()
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(lease.ownerId())
                        .setOwnerIncarnation(lease.ownerIncarnation()).setFencingToken(lease.ownerFence()))).build());
    }

    static SubmitTaskRequest ossTensor(QuerySession session, DatasetNativePartitionPlan.PreparedTensor data,
            org.pangrova.protocol.catalog.LanceOssTensorReadQualification role, StageResourceGrant grant,
            ReadRequest lease, List<ResultColumnLogicalType> originalTypes, Instant now) {
        if (!fitsPage(grant, data.objectBytes()) || grant.getObjectStoreWriteBytes() != 0
                || lease.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || !lease.readId().equals(session.queryId()) || !lease.key().id().tenantId().equals(session.tenantId())
                || !lease.principal().equals(session.userIdentity().principal())) {
            throw new IllegalArgumentException("OSS tensor snapshot differs from its original admitted read");
        }
        var request = TaskRequestFactory.buildLeafTaskRequest(new TaskRequestFactory.LeafTask(
                new StageExecutionContext.Live(session), new TaskRequestFactory.FrozenStagePlan(data.planBytes()),
                new TaskStage(0, TaskPurpose.OUTPUT), 0, grant, List.of(), null, data.splits(),
                new StageTaskDeadline(lease.expiresAt().toEpochMilli(), now), TaskAttemptDescriptor.of(1, 0),
                List.of(), null, originalTypes));
        var canonical = request.taskRequest();
        // An independently proved zero-roster has no provider storage binding, no typed
        // provider marker, and no fake split. The canonical READ executes the original
        // named plan and produces its real typed empty Flight stream.
        if (data.splits().isEmpty()) {
            if (grant.getObjectStoreReadBytes() != 0) {
                throw new IllegalArgumentException("Empty OSS tensor cannot receive an object-read grant");
            }
            return request.withBoundTask(canonical.toBuilder().setAttempt(canonical.getAttempt().toBuilder()
                    .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(lease.ownerId())
                            .setOwnerIncarnation(lease.ownerIncarnation()).setFencingToken(lease.ownerFence())))
                    .build());
        }
        var admission = org.pangrova.protocol.v2.LanceOssTensorSnapshotAdmission.newBuilder()
                .setDatasetManifestSha256(com.google.protobuf.ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(lease.manifestSha256())))
                .setDatasetPinOwner(data.pinOwner()).setReadLeaseId(lease.readId())
                .setTensorAcceptanceSha256(com.google.protobuf.ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(role.acceptanceSha256())))
                .setSourceId(data.splits().get(0).getSourceId())
                .setSelectedSplitRosterSha256(LanceOssSelectedPartitionContract.roster(data.splits()));
        var bound = canonical.toBuilder().setLanceOssTensorSnapshot(admission)
                .setAttempt(canonical.getAttempt().toBuilder()
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(lease.ownerId())
                                .setOwnerIncarnation(lease.ownerIncarnation()).setFencingToken(lease.ownerFence())))
                .build();
        LanceOssSelectedPartitionContract.requireTensorStage(bound);
        return request.withBoundTask(bound);
    }

    private static SubmitTaskRequest physicalPageTask(QuerySession session, byte[] page, DataSplit split,
            long objectBytes, StageResourceGrant grant, ReadRequest lease,
            List<ResultColumnLogicalType> originalTypes, Instant now) {
        if (!fitsPage(grant, objectBytes) || grant.getObjectStoreWriteBytes() != 0) {
            throw new IllegalArgumentException("Physical Dataset object exceeds the admitted Worker resource grant");
        }
        if (lease.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || !lease.readId().equals(session.queryId()) || !lease.key().id().tenantId().equals(session.tenantId())
                || !lease.principal().equals(session.userIdentity().principal())) {
            throw new IllegalStateException("Physical Dataset task differs from its retained read lease");
        }
        // The prepended physical row position shifts any original logical vector result by one column.
        var types = originalTypes.stream().map(type -> type.toBuilder()
                .setColumnIndex(Math.addExact(type.getColumnIndex(), 1)).build()).toList();
        var request = TaskRequestFactory.buildLeafTaskRequest(new TaskRequestFactory.LeafTask(
                new StageExecutionContext.Live(session), new TaskRequestFactory.FrozenStagePlan(page),
                new TaskStage(0, TaskPurpose.OUTPUT), 0, grant, List.of(), null, List.of(split),
                new StageTaskDeadline(lease.expiresAt().toEpochMilli(), now), TaskAttemptDescriptor.of(1, 0),
                List.of(), null, types));
        var canonical = request.taskRequest();
        return request.withBoundTask(canonical.toBuilder().setAttempt(canonical.getAttempt().toBuilder()
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(lease.ownerId())
                        .setOwnerIncarnation(lease.ownerIncarnation()).setFencingToken(lease.ownerFence()))).build());
    }

    static boolean fitsPage(StageResourceGrant grant, long objectBytes) {
        return objectBytes >= 0 && grant.getCpuSlots() > 0 && grant.getNativeMemoryBytes() > 0
                && grant.getShuffleBufferBytes() > 0 && grant.getObjectStoreReadBytes() >= objectBytes;
    }

}
