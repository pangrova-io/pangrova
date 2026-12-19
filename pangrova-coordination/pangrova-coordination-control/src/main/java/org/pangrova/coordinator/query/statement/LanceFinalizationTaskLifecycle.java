package org.pangrova.coordinator.query.statement;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Fences the original private finalizer until its exact Worker confirms Native release. */
final class LanceFinalizationTaskLifecycle {
    private final QueryStateJournal journal;
    private final TaskDispatcher tasks;
    private final long exitWaitMillis;

    LanceFinalizationTaskLifecycle(QueryStateJournal journal, TaskDispatcher tasks, Duration exitWait) {
        this.journal = Objects.requireNonNull(journal);
        this.tasks = Objects.requireNonNull(tasks);
        exitWaitMillis = Objects.requireNonNull(exitWait).toMillis();
        if (exitWaitMillis <= 0) throw new IllegalArgumentException("Lance finalization exit wait must be bounded");
    }

    void issue(TaskStateEvent event) {
        journal.appendTaskIssuancesSync(List.of(event));
    }

    TaskReport retainJoined(TaskStateEvent event) throws IOException {
        var seal = TaskAdmissionSealRequest.parseFrom(event.issuance().admissionSeal());
        var pending = tasks.recoverTaskDrain(event);
        final SchedulerCancelResult result;
        try {
            result = pending.get(exitWaitMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException failure) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for the original Lance finalization owner", failure);
        } catch (ExecutionException | TimeoutException failure) {
            pending.cancel(true);
            throw new IOException("The original Lance finalization owner has no confirmed exit", failure);
        }
        var compact = requireJoined(seal, result);
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        journal.retainJoinedTaskDrain(attempt.getQueryOrJobId(), attempt.getTaskId(), owner.getOwnerIncarnation(),
                owner.getFencingToken(), Sha256Digests.sha256Hex(attempt.toByteArray()), compact.toByteArray());
        return compact;
    }

    static TaskReport requireJoined(TaskAdmissionSealRequest seal, SchedulerCancelResult result) throws IOException {
        var reply = result.executionDrainReceipt();
        var attempt = seal.getAttempt();
        if (!result.isSuccess() || reply == null || !attempt.equals(reply.getAttempt())
                || reply.getExecutionDrainState() != ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                || reply.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED
                || !LanceCompactionFinalCommand.JOINED_CODE.equals(reply.getError().getCode())) {
            throw new IOException("The exact Lance finalization Native owner has not proven its release");
        }
        return CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(reply);
    }
}
