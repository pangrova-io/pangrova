package org.pangrova.protocol.task;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

/** Validation shared by ordinary canonical reports and the exact admission-seal control response. */
public final class CanonicalExecutionDrainReports {
    /** Maximum serialized task status accepted on the control channel. */
    public static final int MAX_CANONICAL_BYTES = 4 * 1024 * 1024;

    private CanonicalExecutionDrainReports() {}

    /** Decodes one bounded HTTP control response and validates its exact issued authority. */
    public static TaskReport decode(byte[] encoded, TaskAttemptId expected) {
        if (encoded == null || encoded.length == 0 || encoded.length > MAX_CANONICAL_BYTES) {
            throw invalid("Execution drain receipt exceeds the canonical control envelope");
        }
        try {
            TaskReport status = TaskReport.parseFrom(encoded);
            if (!status.hasAttempt()) {
                throw invalid("Native status is missing its fenced attempt identity");
            }
            validateReceipt(status, expected);
            return status;
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Malformed canonical Native TaskReport", e);
        }
    }

    /** Checks execution origin and drain state for ordinary terminal reports and compact receipts. */
    public static void validateOrigin(TaskReport status) {
        if (status.hasCdcEventTime()
                && (status.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED
                || status.getState() != TaskState.TASK_STATE_FINISHED
                || status.getExecutionDrainState()
                        != ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED)) {
            throw invalid("CDC event-time evidence is not a successful bounded Worker receipt");
        }
        switch (status.getReportOrigin()) {
            case TASK_REPORT_ORIGIN_NATIVE -> { }
            case TASK_REPORT_ORIGIN_WORKER_RECONCILED -> {
                if (!unsuccessful(status)) {
                    throw invalid("Worker-reconciled TaskReport cannot claim success");
                }
                if (!status.hasError()) {
                    throw invalid("Worker-reconciled TaskReport needs a structured error");
                }
            }
            case TASK_REPORT_ORIGIN_WORKER_EXECUTED -> {
                if (status.getState() != TaskState.TASK_STATE_FINISHED || status.hasError()) {
                    throw invalid("Worker-JVM execution report must be a successful terminal report");
                }
            }
            case TASK_REPORT_ORIGIN_UNSPECIFIED, UNRECOGNIZED ->
                    throw invalid("terminal TaskReport has no valid report origin");
            default -> throw invalid("terminal TaskReport has no valid report origin");
        }
        switch (status.getExecutionDrainState()) {
            case EXECUTION_DRAIN_STATE_UNSPECIFIED -> { }
            case EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED -> {
                if (!terminal(status)) {
                    throw invalid("Released Native owner has a nonterminal receipt");
                }
            }
            case EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER -> {
                if (status.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED
                        || !unsuccessful(status) || status.hasNativeTaskStats()) {
                    throw invalid("No-owner receipt violates its sealed Worker admission authority");
                }
            }
            case EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED -> {
                if (status.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED
                        || status.getState() != TaskState.TASK_STATE_FINISHED
                        || status.hasError() || status.hasNativeTaskStats()) {
                    throw invalid("Worker-JVM completion receipt contradicts its execution authority");
                }
            }
            case EXECUTION_DRAIN_STATE_WORKER_INCARNATION_RETIRED -> {
                if (status.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED
                        || status.getState() != TaskState.TASK_STATE_CANCELLED
                        || !status.getAttempt().hasWorkerExecutionIdentity() || status.hasNativeTaskStats()
                        || !status.getError().getCode().equals("WORKER_INCARNATION_RETIRED")) {
                    throw invalid("Retired Worker receipt lacks its exact physical incarnation authority");
                }
            }
            case UNRECOGNIZED -> throw invalid("Unknown execution drain state");
            default -> throw invalid("Unknown execution drain state");
        }
    }

    private static void validateReceipt(TaskReport status, TaskAttemptId expected) {
        if (expected == null || !status.getUnknownFields().asMap().isEmpty()
                || !status.getAttempt().equals(expected)
                || status.getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED
                || !terminal(status)) {
            throw invalid("Execution drain receipt has no exact issued terminal authority");
        }
        validateOrigin(status);
        validateErrorAndStatistics(status);
        if (hasExecutionPayload(status)) {
            throw invalid("Compact execution drain receipt cannot claim execution/output payload");
        }
    }

    private static boolean hasExecutionPayload(TaskReport status) {
        return status.hasCoverage() || status.hasUsage() || status.hasApproximation() || status.hasArtifactWork()
                || status.hasNativeTaskStats() || status.hasNativeObjectReads() || status.hasNativeResultDelivery()
                || status.hasCdcEventTime() || status.hasCompactionStageReceipt() || status.hasOutputManifestChecksum()
                || !status.getWinningAttemptId().isEmpty()
                || status.getError().getFailedPartitionIdsCount() != 0;
    }

    private static void validateErrorAndStatistics(TaskReport status) {
        if (status.getState() == TaskState.TASK_STATE_FINISHED && status.hasError()
                || status.getState() == TaskState.TASK_STATE_FAILED && !status.hasError()) {
            throw invalid("Execution drain receipt contradicts its terminal error state");
        }
        if (status.hasError()) {
            var error = status.getError();
            if (!error.getUnknownFields().asMap().isEmpty() || error.getCode().isBlank()
                    || error.getMessage().isBlank() || error.getFailedComponent().isBlank()
                    || error.getErrorClass() == org.pangrova.protocol.v2.ErrorClass.ERROR_CLASS_UNSPECIFIED
                    || error.getErrorClass() == org.pangrova.protocol.v2.ErrorClass.UNRECOGNIZED) {
                throw invalid("Execution drain receipt lost its canonical error classification");
            }
        }
        if (status.hasNativeTaskStats() && !status.getNativeTaskStats().getUnknownFields().asMap().isEmpty()) {
            throw invalid("Execution drain statistics are outside the negotiated descriptor");
        }
    }

    private static boolean unsuccessful(TaskReport status) {
        return status.getState() == TaskState.TASK_STATE_FAILED || status.getState() == TaskState.TASK_STATE_CANCELLED;
    }
    private static boolean terminal(TaskReport status) {
        return unsuccessful(status) || status.getState() == TaskState.TASK_STATE_FINISHED;
    }
    private static IllegalArgumentException invalid(String message) { return new IllegalArgumentException(message); }
}
