package org.pangrova.worker.task.report;

import org.pangrova.protocol.rest.task.TaskStatusReport;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Reports task execution status to the Coordinator.
 *
 * <p>Implementation: {@link RemoteTaskStatusReporter} — sends a real HTTP POST
 * to the Coordinator's {@code /v1/task/status-report} endpoint via JDK HttpClient.</p>
 */
public interface TaskStatusReporter {

    void report(TaskStatusReport report);

    /**
     * Publishes best-effort progress without making execution completion depend on its transport ACK.
     * Inline observers may consume the report immediately; remote implementations must not wait for
     * acknowledgement. The report already owns its exact monotonic sequence before this call.
     */
    default void reportProgress(TaskStatusReport report) {
        report(report);
    }

    /** Completes only after the terminal delivery has been acknowledged. */
    default CompletionStage<Void> reportTerminal(TaskStatusReport report) {
        report(report);
        return CompletableFuture.completedFuture(null);
    }
}
