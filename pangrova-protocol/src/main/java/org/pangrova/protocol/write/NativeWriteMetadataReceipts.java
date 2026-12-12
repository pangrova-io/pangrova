package org.pangrova.protocol.write;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;

/** The exact returned SDK write manifest and the same successful joined Native task's observation. */
@Internal
public final class NativeWriteMetadataReceipts {
    private NativeWriteMetadataReceipts() {}

    /** Ordinary writes may have another existing format-specific receipt rather than this SDK manifest. */
    public static void requireIfPresent(TaskRequest task, TaskReport report, byte[] metadata) {
        if (task.getTaskKind() == TaskKind.TASK_KIND_WRITE && report.hasOutputManifestChecksum()) {
            require(task, report, metadata);
        }
    }

    /** Requires this producer's actual closed output metadata, not merely a finished task or publication claim. */
    public static void require(TaskRequest task, TaskReport report, byte[] metadata) {
        if (task.getTaskKind() != TaskKind.TASK_KIND_WRITE || !report.getAttempt().equals(task.getAttempt())
                || report.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                || report.getState() != TaskState.TASK_STATE_FINISHED || report.hasError()
                || report.getExecutionDrainState() != ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                || report.getCoverage().getCompletionState() != CompletionState.COMPLETION_STATE_COMPLETE
                || !report.hasNativeTaskStats() || metadata == null || metadata.length == 0
                || !report.hasOutputManifestChecksum()
                || !report.getOutputManifestChecksum().equals(ProtocolChecksums.sha256(metadata))) {
            throw new IllegalArgumentException("Native write requires its exact joined SDK output metadata receipt");
        }
    }
}
