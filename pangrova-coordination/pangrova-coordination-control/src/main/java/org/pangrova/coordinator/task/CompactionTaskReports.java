package org.pangrova.coordinator.task;

import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskReport;

/** Borrowed tracking operations for an already admitted COMPACT stage and its report publication. */
public interface CompactionTaskReports {
    SubmitTaskRequest getTaskRequest(String taskId);

    boolean updateTaskState(String queryId, String taskId, String workerState);

    TaskReportPublication enterReportPublication(SubmitTaskRequest request, TaskStatusReport report,
            boolean resourceOnly);

    void recordExecutionDrain(SubmitTaskRequest request, TaskReport report);

    void signalTaskTerminal(String queryId, String taskId);

    boolean unregisterRecordedDrainedTask(String taskId);
}
