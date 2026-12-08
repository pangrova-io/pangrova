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
        return physicalPageTask(session, page.planBytes(), split, objectBytes, grant, lease, originalTypes, now);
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
