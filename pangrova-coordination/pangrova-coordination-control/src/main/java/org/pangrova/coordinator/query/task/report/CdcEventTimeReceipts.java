package org.pangrova.coordinator.query.task.report;

import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence.RangeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange;
import org.pangrova.protocol.task.CanonicalCdcEventTimeReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;

import java.util.Optional;

/** Decodes canonical Worker observations into the sole existing durable CDC evidence domain. */
public final class CdcEventTimeReceipts {
    private CdcEventTimeReceipts() {}

    /** Ordinary report validation preserves old drain evidence without inferring new observed intervals. */
    public static void validate(TaskRequest issued, TaskReport report) {
        if (report.hasCdcEventTime() || issued != null && issued.getTaskKind() == TaskKind.TASK_KIND_CDC_INGEST
                && !issued.getCdcIngest().getSourceIncarnation().isBlank()
                && report.getState() == TaskState.TASK_STATE_FINISHED) {
            decode(issued, report);
        }
    }

    /** New V235-admitted Worker execution must have exact, complete positive source observations. */
    public static CdcCommitEventTimeEvidence decode(TaskRequest issued, TaskReport report) {
        if (issued == null || report == null || !report.hasCdcEventTime()
                || !report.getUnknownFields().asMap().isEmpty()
                || !report.getAttempt().equals(issued.getAttempt())
                || report.getState() != TaskState.TASK_STATE_FINISHED
                || report.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED
                || report.getExecutionDrainState() != ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED
                || report.hasError()) {
            throw new IllegalArgumentException("CDC task has no exact successful Worker event-time receipt");
        }
        var evidence = report.getCdcEventTime();
        CanonicalCdcEventTimeReports.requireBound(issued, evidence);
        var ranges = evidence.getRangesList().stream().map(range -> {
            var identity = range.getRange();
            return new RangeEvidence(new OffsetRange(identity.getTopic(), identity.getPartition(),
                    identity.getStartOffset(), identity.getEndOffset()), range.getConsumedRecords(),
                    range.getControlRecords(), range.getDecodedEnvelopes(), range.getMissingEventTimes(),
                    range.hasEarliest() ? Optional.of(CanonicalCdcEventTimeReports.timestamp(range.getEarliest()))
                            : Optional.empty(),
                    range.hasLatest() ? Optional.of(CanonicalCdcEventTimeReports.timestamp(range.getLatest()))
                            : Optional.empty());
        }).toList();
        return new CdcCommitEventTimeEvidence(evidence.getFormatId(), ranges);
    }
}
