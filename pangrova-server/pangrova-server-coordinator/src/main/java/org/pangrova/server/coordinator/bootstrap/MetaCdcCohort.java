package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution;
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution.JoinedTask;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;

/** An original CDC redo carries its exact bounded Worker drain receipts in issuance order. */
final class MetaCdcCohort {
    private static final int FORMAT = 0x43444301;

    private MetaCdcCohort() {}

    static void write(DataOutputStream out, CdcPreparedExecution execution) throws IOException {
        out.writeInt(FORMAT);
        out.writeInt(execution.joinedTasks().size());
        for (var joined : execution.joinedTasks()) {
            var content = joined.compactReceipt();
            var original = original(execution.intent(), content);
            if (!original.taskId().equals(joined.taskId())
                    || !original.attemptSha256().equals(joined.attemptSha256())) {
                throw new IOException("CDC receipt does not match its issued task");
            }
            out.writeInt(content.length);
            out.write(content);
            out.write(Sha256Digests.sha256().digest(content));
        }
    }

    static CdcPreparedExecution read(DataInputStream in, WriteCommitEntry intent) throws IOException {
        if (in.readInt() != FORMAT) throw new IOException("Missing CDC Worker cohort");
        int count = in.readInt();
        if (count < 1 || count > CdcPreparedExecution.MAX_TASKS) throw new IOException("Invalid CDC task count");
        var tasks = new ArrayList<JoinedTask>(count);
        for (int i = 0; i < count; i++) {
            int length = in.readInt();
            if (length < 1 || length > CdcPreparedExecution.MAX_RECEIPT_BYTES || length > in.available()) {
                throw new IOException("Invalid CDC receipt length");
            }
            var bytes = in.readNBytes(length);
            var digest = Sha256Digests.sha256().digest(bytes);
            if (!Arrays.equals(digest, in.readNBytes(digest.length))) {
                throw new IllegalArgumentException("Changed original CDC Worker receipt");
            }
            tasks.add(original(intent, bytes));
        }
        return new CdcPreparedExecution(intent, tasks);
    }

    private static JoinedTask original(WriteCommitEntry entry, byte[] content) throws IOException {
        var report = TaskReport.parseFrom(content);
        var attempt = report.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (report.getState() != TaskState.TASK_STATE_FINISHED
                || report.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED
                || report.getExecutionDrainState() != ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED
                || !attempt.hasWorkerExecutionIdentity() || !entry.queryId().equals(attempt.getQueryOrJobId())
                || !entry.ownerId().equals(owner.getOwnerId())
                || !entry.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || entry.executionFencingToken() != owner.getFencingToken()
                || entry.executionFencingToken() != attempt.getFencingToken()
                || !Arrays.equals(CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report).toByteArray(),
                        content)) {
            throw new IOException("CDC receipt belongs to a different original or unjoined Worker");
        }
        return new JoinedTask(attempt.getTaskId(), Sha256Digests.sha256Hex(attempt.toByteArray()), content);
    }
}
