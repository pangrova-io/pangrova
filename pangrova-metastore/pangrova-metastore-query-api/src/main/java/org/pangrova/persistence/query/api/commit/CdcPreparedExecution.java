package org.pangrova.persistence.query.api.commit;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import java.util.List;
import java.util.Objects;

/** Exact bounded original Worker cohort, retained after staging and before connector publication. */
public record CdcPreparedExecution(WriteCommitEntry intent, List<JoinedTask> joinedTasks) {
    public static final int MAX_TASKS = 8;
    private static final int MAX_RECEIPT_BYTES = 65_536;

    public CdcPreparedExecution {
        Objects.requireNonNull(intent, "intent");
        if (intent.state() != WriteCommitState.PENDING || intent.ownerId() == null
                || intent.cdcSource() == null || intent.cdcSource().physicalSource().isEmpty()) {
            throw new IllegalArgumentException("Prepared CDC requires an owned exact pending write");
        }
        joinedTasks = List.copyOf(joinedTasks);
        if (joinedTasks.isEmpty() || joinedTasks.size() > MAX_TASKS
                || joinedTasks.stream().map(JoinedTask::taskId).distinct().count() != joinedTasks.size()) {
            throw new IllegalArgumentException("Prepared CDC requires one unique bounded joined Worker cohort");
        }
    }

    /** Opaque canonical Worker drain bytes; the persistence layer binds their attempt to original issuance. */
    public record JoinedTask(String taskId, String attemptSha256, byte[] compactReceipt) {
        public JoinedTask {
            Objects.requireNonNull(taskId, "taskId");
            Sha256Digests.requireSha256(attemptSha256, "attemptSha256");
            Objects.requireNonNull(compactReceipt, "compactReceipt");
            if (taskId.isBlank() || compactReceipt.length == 0 || compactReceipt.length > MAX_RECEIPT_BYTES) {
                throw new IllegalArgumentException("Invalid bounded CDC Worker drain receipt");
            }
            compactReceipt = compactReceipt.clone();
        }

        @Override public byte[] compactReceipt() { return compactReceipt.clone(); }
    }
}
