package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.meta.v1.TaskWindowCancelAction;
import org.pangrova.protocol.meta.v1.TaskWindowCompleteAction;
import org.pangrova.protocol.meta.v1.TaskWindowDrainState;
import org.pangrova.protocol.meta.v1.TaskWindowInterval;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;

import java.util.Arrays;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.sha256;

/** A successful stage is not a physical exit. Only an independent, canonical drain settles the slot. */
final class CompactionSettlement {
    private CompactionSettlement() {}

    static TaskWindowMutationRequest finish(TaskWindowMutationRequest.Builder draft, TaskRequest original,
            long fencingToken, byte[] receipt, CompactionWindow.Output output) {
        return finish(draft, CanonicalTaskAdmissionSeals.create(original), fencingToken, receipt, output);
    }

    static TaskWindowMutationRequest finish(TaskWindowMutationRequest.Builder draft,
            org.pangrova.protocol.v2.TaskAdmissionSealRequest seal, long fencingToken, byte[] receipt,
            CompactionWindow.Output output) {
        var attempt = seal.getAttempt();
        var owner = draft.getOwner().getIdentity();
        var fence = TaskWindowOwnerFence.newBuilder().setExecutionId(attempt.getQueryOrJobId())
                .setOwnerId(owner.getCoordinatorId()).setOwnerIncarnation(owner.getIncarnation())
                .setFencingToken(fencingToken);
        var checksum = seal.getCanonicalRequestChecksum().getDigest();
        var id = sha256(attempt.toByteString()).substring(0, 16);
        var drain = CanonicalExecutionDrainReports.decode(receipt, attempt);
        require(Arrays.equals(drain.toByteArray(), receipt), "Noncanonical compaction drain");
        if (drain.getState() != TaskState.TASK_STATE_FINISHED) {
            require(output == null && (drain.getState() == TaskState.TASK_STATE_CANCELLED
                    || drain.getState() == TaskState.TASK_STATE_FAILED), "Invalid cancelled compaction");
            return draft.setCancel(TaskWindowCancelAction.newBuilder().setOwnerFence(fence).setSlotIndex(0)
                    .setAttemptNumber(1).setAttemptId(id).setRequestChecksum(checksum).setCancelWindow(true)
                    .setProvenDrain(true).setDrainProofSha256(sha256(drain.toByteString()))).build();
        }
        require(output != null && drain.getExecutionDrainState()
                == ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED
                && output.revision().sizeBytes() == receipt.length
                && output.sha256().equals(Sha256Digests.sha256Hex(receipt)), "Invalid compaction drain reference");
        var completion = TaskWindowCompleteAction.newBuilder().setOwnerFence(fence)
                .setSlotIndex(0).setAttemptNumber(1).setAttemptId(id).setRequestChecksum(checksum)
                .setOutcome(TaskWindowOutcome.TASK_WINDOW_OUTCOME_FINISHED)
                .setDrainState(TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_DRAINED)
                .setWinningAttemptNumber(1).setCanonicalOutputManifestRef(
                        ReadTaskWindow.reference(new ObjectRef(output.revision(), output.sha256())))
                .addCoverage(TaskWindowInterval.newBuilder().setStart(0).setEnd(0));
        var digest = TaskWindowCompletion.reportDigest(draft.setComplete(completion).build(), attempt.getTaskId());
        return draft.setComplete(completion.setReportSha256(digest)).build();
    }
}
