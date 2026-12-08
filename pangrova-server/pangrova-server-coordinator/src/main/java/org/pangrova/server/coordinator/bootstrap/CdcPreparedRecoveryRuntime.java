package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.postgresql.transaction.JdbcCdcPreparedExecutionStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcCdcPreparedExecutionStore.RetainedTask;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

import java.util.Objects;

/** Dedicated positive recovery for already joined, committed CDC Worker executions. */
final class CdcPreparedRecoveryRuntime {
    private final HighAvailabilityCoordinationService coordination;
    private final JdbcCdcPreparedExecutionStore prepared;

    CdcPreparedRecoveryRuntime(HighAvailabilityCoordinationService coordination,
            JdbcCdcPreparedExecutionStore prepared) {
        this.coordination = Objects.requireNonNull(coordination);
        this.prepared = Objects.requireNonNull(prepared);
    }

    RecoveredTaskDrainPoll.CdcVisit visit(ExecutionAnchor claim) {
        var original = prepared.observe(claim.executionId());
        if (original.isEmpty()) return RecoveredTaskDrainPoll.CdcVisit.OTHER;
        if (original.stream().anyMatch(task -> !isJoinedOriginal(claim, task))) {
            // No trustworthy original validation means no eligible retirement. Keep evidence intact.
            coordination.yieldExecution(claim);
            return RecoveredTaskDrainPoll.CdcVisit.DEFERRED;
        }
        if (!prepared.confirmRecovered(claim, original)) {
            // The stream's legitimate maintenance owner applies the exact committed offset receipt.
            // Do not steal its checkpoint grant or keep an idle HA recovery lease indefinitely.
            coordination.yieldExecution(claim);
            return RecoveredTaskDrainPoll.CdcVisit.DEFERRED;
        }
        try {
            if (coordination.releaseDrainedRecoveryClaim(claim, false)
                    || coordination.isQueryRetired(claim.executionId())) {
                return RecoveredTaskDrainPoll.CdcVisit.RETIRED;
            }
        } catch (RuntimeException uncertain) {
            try {
                if (coordination.isQueryRetired(claim.executionId())) {
                    return RecoveredTaskDrainPoll.CdcVisit.RETIRED;
                }
            } catch (RuntimeException unavailable) {
                if (uncertain != unavailable) uncertain.addSuppressed(unavailable);
            }
            throw uncertain;
        }
        return RecoveredTaskDrainPoll.CdcVisit.RETRY;
    }

    private static boolean isJoinedOriginal(ExecutionAnchor claim, RetainedTask retained) {
        try {
            var joined = retained.joinedTask();
            var report = TaskReport.parseFrom(joined.compactReceipt());
            var attempt = report.getAttempt();
            var owner = attempt.getExecutionOwner();
            return report.getState() == TaskState.TASK_STATE_FINISHED
                    && report.getReportOrigin() == TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED
                    && report.getExecutionDrainState()
                            == ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED
                    && attempt.hasWorkerExecutionIdentity() && claim.executionId().equals(attempt.getQueryOrJobId())
                    && joined.taskId().equals(attempt.getTaskId())
                    && retained.originalOwner().equals(owner.getOwnerId())
                    && retained.originalIncarnation().equals(owner.getOwnerIncarnation())
                    && retained.originalToken() == owner.getFencingToken()
                    && retained.originalToken() == attempt.getFencingToken()
                    && retained.originalToken() < claim.fencingToken()
                    && joined.attemptSha256().equals(Sha256Digests.sha256Hex(attempt.toByteArray()))
                    && CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report).equals(report);
        } catch (InvalidProtocolBufferException | IllegalArgumentException invalid) {
            return false;
        }
    }
}
