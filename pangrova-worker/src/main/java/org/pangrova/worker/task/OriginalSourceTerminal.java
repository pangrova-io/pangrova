package org.pangrova.worker.task;

import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskRequest;

/** Keeps the actual Native result in its original Worker until Meta acknowledges the exact durable terminal. */
public interface OriginalSourceTerminal {
    /** Captures immutable inputs only. Returned action performs I/O outside the task publication lock. */
    void nativeStageResult(org.pangrova.protocol.v2.LanceBlobStageControlRequest stage, String invocation, int action,
            Integer ordinal, com.google.protobuf.ByteString bytes);

    Runnable retain(TaskRequest issued, TaskStatusReport report);
}
