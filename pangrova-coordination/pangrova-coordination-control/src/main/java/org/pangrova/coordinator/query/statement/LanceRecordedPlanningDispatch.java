package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryPlanResult;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReportOrigin;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Orders the actual original durable task, private planning and real physical exit evidence. */
@Internal
public final class LanceRecordedPlanningDispatch {
    /** Planning owns its own task window and has no SQL query journal entry. */
    public interface Journal {
        void issue(CompactionPlanningRequest request, LanceRecordedPlanningIssuance issued) throws IOException;
        void release(CompactionPlanningRequest request, LanceRecordedPlanningIssuance issued, byte[] joined)
                throws IOException;
    }

    private final Journal journal;
    private final TaskDispatcher taskControl;
    private final LanceRecordedPlanningClient remote;
    private final long exitWaitMillis;

    /** Uses only the existing task journal, signed private planning client and existing seal control. */
    public LanceRecordedPlanningDispatch(Journal journal, TaskDispatcher taskControl,
            LanceRecordedPlanningClient remote, Duration exitWait) {
        this.journal = Objects.requireNonNull(journal);
        this.taskControl = Objects.requireNonNull(taskControl);
        this.remote = Objects.requireNonNull(remote);
        exitWaitMillis = Objects.requireNonNull(exitWait).toMillis();
        if (exitWaitMillis <= 0) throw new IllegalArgumentException("Lance planner exit wait must be bounded");
    }

    /** Exposes a plan only once the original issuance and actual Native exit have both been committed. */
    public LanceOrdinaryPlanResult.Prepared prepare(LanceRecordedPlanningClient.OriginalPlanner target,
            LanceRecordedPlanningIssuance issued, CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource retained, LanceOrdinaryRewriteGroup.Profile profile)
            throws IOException {
        var locator = LanceRecordedPlanningCommand.from(request, retained, profile);
        locator.requireSeal(issued.seal(), request.deadlineEpochMs());
        var event = issued.event();
        if (!target.endpoint().getHost().equalsIgnoreCase(event.issuance().workerHost())
                || !target.workerId().equals(event.workerId())
                || target.controlPort() != event.issuance().workerHttpPort()
                || !target.worker().toProto().equals(issued.seal().getAttempt().getWorkerExecutionIdentity())) {
            throw new IllegalArgumentException("Original Lance planner target differs from its durable Worker");
        }
        target.requireCurrent().run();
        journal.issue(request, issued);
        // A transport failure leaves the exact durable issuance available to ordinary recovery. It is not success.
        var result = remote.prepare(target, request, retained, profile);
        retainJoined(request, issued);
        target.requireCurrent().run();
        return result;
    }

    private void retainJoined(CompactionPlanningRequest request, LanceRecordedPlanningIssuance issued)
            throws IOException {
        var pending = taskControl.recoverTaskDrain(issued.event());
        final org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult exit;
        try {
            exit = pending.get(exitWaitMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException failure) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while checking the Lance planner exit", failure);
        } catch (ExecutionException | TimeoutException failure) {
            pending.cancel(true);
            throw new IOException("The original Lance planner has no confirmed exit", failure);
        }
        var compact = requireJoined(issued, exit);
        journal.release(request, issued, compact.toByteArray());
    }

    static org.pangrova.protocol.v2.TaskReport requireJoined(LanceRecordedPlanningIssuance issued,
            org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult exit) throws IOException {
        var attempt = issued.seal().getAttempt();
        var actual = exit.executionDrainReceipt();
        if (!exit.isSuccess() || actual == null || !attempt.equals(actual.getAttempt())
                || actual.getExecutionDrainState() != ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                || actual.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED
                || !LanceRecordedPlanningCommand.JOINED_CODE.equals(actual.getError().getCode())) {
            throw new IOException("The exact original Lance planning Native owner has not proven its release");
        }
        return CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(actual);
    }
}
