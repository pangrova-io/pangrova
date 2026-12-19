package org.pangrova.query.api.journal;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable journal event for task state transitions.
 * Captures the essential state needed to rebuild task tracking on HA recovery.
 *
 * @param queryId        owning query identifier (required)
 * @param taskId         unique task identifier (required)
 * @param workerId       the Worker executing this task (nullable for pre-dispatch events)
 * @param state          the task state at this transition point (required)
 * @param stageId        the stage this task belongs to
 * @param reportSequence monotonically increasing sequence for deduplication
 * @param context        immutable identity, original time and issuing owner
 * @param issuance       committed pre-dispatch authority for an initial scheduled fact
 * @param reportAuthority exact execution grant used by a Worker status report
 */
@Experimental
public record TaskStateEvent(
        JournalEventContext context,
        String queryId,
        String taskId,
        String workerId,
        String state,
        int stageId,
        long reportSequence,
        TaskIssuance issuance,
        ReportAuthority reportAuthority
) {
    public TaskStateEvent(JournalEventContext context, String queryId, String taskId, String workerId,
            String state, int stageId, long reportSequence) {
        this(context, queryId, taskId, workerId, state, stageId, reportSequence, null, null);
    }

    public TaskStateEvent(JournalEventContext context, String queryId, String taskId, String workerId,
            String state, int stageId, long reportSequence, TaskIssuance issuance) {
        this(context, queryId, taskId, workerId, state, stageId, reportSequence, issuance, null);
    }

    public TaskStateEvent {
        Objects.requireNonNull(context, "context must not be null");
        Objects.requireNonNull(queryId, "queryId must not be null");
        Objects.requireNonNull(taskId, "taskId must not be null");
        Objects.requireNonNull(state, "state must not be null");
        if (issuance != null && (!"SCHEDULED".equals(state) || reportSequence != 0 || workerId == null
                || context.coordinatorId() == null)) {
            throw new IllegalArgumentException("Only an exact scheduled event may carry task issuance");
        }
        if (reportAuthority != null && (issuance != null || workerId == null || context.coordinatorId() == null)) {
            throw new IllegalArgumentException("A Worker report requires its exact issuing owner");
        }
        if (reportAuthority != null && reportAuthority.compactionOutput() != null
                && (!"FINISHED".equals(state) || reportSequence <= 0)) {
            throw new IllegalArgumentException("Compaction stage output requires its successful terminal event");
        }
    }

    /** Original issuing grant carried by the validated task attempt. */
    public record ReportAuthority(String ownerIncarnation, long fencingToken, CompactionOutput compactionOutput) {
        public ReportAuthority(String ownerIncarnation, long fencingToken) {
            this(ownerIncarnation, fencingToken, null);
        }

        public ReportAuthority {
            if (Objects.requireNonNull(ownerIncarnation, "ownerIncarnation").isBlank() || fencingToken <= 0) {
                throw new IllegalArgumentException("Invalid Worker report execution grant");
            }
        }
    }

    /** Immutable exact output projection and original canonical report bytes, not a drain or publication. */
    public record CompactionOutput(UUID issuanceEventId, String outputInventorySha256, String receiptReference,
            int outputFiles, long outputBytes, byte[] canonicalReport) {
        private static final int MAX_REPORT_BYTES = 65_536;

        public CompactionOutput {
            Objects.requireNonNull(issuanceEventId);
            Sha256Digests.requireSha256(outputInventorySha256, "staged inventory");
            Objects.requireNonNull(receiptReference);
            Objects.requireNonNull(canonicalReport);
            if (receiptReference.isBlank() || receiptReference.length() > MAX_REPORT_BYTES
                    || outputFiles < 0 || outputBytes < 0
                    || outputFiles == 0 && outputBytes != 0
                    || canonicalReport.length == 0 || canonicalReport.length > MAX_REPORT_BYTES) {
                throw new IllegalArgumentException("Invalid bounded compaction stage output");
            }
            canonicalReport = canonicalReport.clone();
        }

        @Override public byte[] canonicalReport() { return canonicalReport.clone(); }

        @Override
        public boolean equals(Object other) {
            return other instanceof CompactionOutput output && issuanceEventId.equals(output.issuanceEventId)
                    && outputInventorySha256.equals(output.outputInventorySha256)
                    && receiptReference.equals(output.receiptReference)
                    && outputFiles == output.outputFiles && outputBytes == output.outputBytes
                    && Arrays.equals(canonicalReport, output.canonicalReport);
        }

        @Override
        public int hashCode() {
            return 31 * Objects.hash(issuanceEventId, outputInventorySha256, receiptReference, outputFiles, outputBytes)
                    + Arrays.hashCode(canonicalReport);
        }
    }
}
