package org.pangrova.coordinator.query.task;

import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskReport;

import java.util.Optional;

/** Installed stage-report callback owned by the compaction workflow, never by generic task tracking. */
public interface CompactionStageReportSink {
    boolean accept(SubmitTaskRequest expected, TaskStatusReport report, Optional<TaskReport> canonical);
}
