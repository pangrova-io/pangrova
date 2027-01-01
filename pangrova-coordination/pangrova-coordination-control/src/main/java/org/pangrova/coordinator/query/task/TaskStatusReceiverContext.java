package org.pangrova.coordinator.query.task;

import org.pangrova.query.runtime.QueryManager;

import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.report.GenerationWorkReportSink;
import org.pangrova.query.api.stage.StageCompletionCallback;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.query.lifecycle.QueryStateJournalPort;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.scheduler.speculation.DuplicateTaskResolver;
import org.pangrova.scheduler.speculation.SpeculativeTaskLauncher;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Groups TaskStatusReceiver dependencies into a single parameter object.
 * Core dependencies (queryManager, taskTracker, workerManager) are required;
 * speculation dependencies (speculativeLauncher, duplicateResolver, taskDispatcher)
 * are nullable — speculation is disabled when null.
 * Write commit dependencies (catalogRegistry, writeCommitTracker) are nullable —
 * native write commit is disabled when null.
 * Stage completion callback (stageCompletionCallback) is nullable — DAG task→stage
 * bridge is disabled when null.
 * Write commit journal is required and selected by the caller; Core never chooses a backend.
 */
public record TaskStatusReceiverContext(
        QueryManager queryManager,
        CoordinatorTaskTracker taskTracker,
        WorkerManager workerManager,
        SpeculativeTaskLauncher speculativeLauncher,
        DuplicateTaskResolver duplicateResolver,
        TaskDispatcher taskDispatcher,
        QueryStateJournalPort stateJournal,
        CatalogRegistry catalogRegistry,
        NativeWriteCommitTracker writeCommitTracker,
        StageCompletionCallback stageCompletionCallback,
        LineageEventEmitter lineageEmitter,
        WriteCommitJournal writeCommitJournal,
        ManagedWriteJournal.CommitAuthority managedWrite,
        GenerationWorkReportSink artifactWorkReportSink) {

    public TaskStatusReceiverContext(QueryManager queryManager, CoordinatorTaskTracker taskTracker,
            WorkerManager workerManager, SpeculativeTaskLauncher speculativeLauncher,
            DuplicateTaskResolver duplicateResolver, TaskDispatcher taskDispatcher,
            QueryStateJournalPort stateJournal, CatalogRegistry catalogRegistry,
            NativeWriteCommitTracker writeCommitTracker, StageCompletionCallback stageCompletionCallback,
            LineageEventEmitter lineageEmitter, WriteCommitJournal journal, GenerationWorkReportSink sink) {
        this(queryManager, taskTracker, workerManager, speculativeLauncher, duplicateResolver, taskDispatcher,
                stateJournal, catalogRegistry, writeCommitTracker, stageCompletionCallback,
                lineageEmitter, journal, null, sink);
    }

    public TaskStatusReceiverContext {
        checkNotNull(queryManager, "queryManager must not be null");
        checkNotNull(taskTracker, "taskTracker must not be null");
        checkNotNull(workerManager, "workerManager must not be null");
        // speculativeLauncher is nullable — speculation disabled when null
        // duplicateResolver is nullable — speculation disabled when null
        // taskDispatcher is nullable — speculation disabled when null
        // stateJournal is nullable — defaults to the QueryManager's exact journal owner
        // catalogRegistry is nullable for reads. An allocated write must still reach its commit authority.
        // writeCommitTracker is nullable — native write commit disabled when null
        // stageCompletionCallback is nullable — DAG bridge disabled when null
        // lineageEmitter is nullable — lineage disabled when null
        if (writeCommitTracker != null && writeCommitTracker.managedInserts().isPresent()) {
            checkNotNull(managedWrite, "Managed INSERT requires a guarded journal");
            if (writeCommitJournal != null || catalogRegistry != null) {
                throw new IllegalArgumentException("Managed INSERT cannot select a second commit authority");
            }
        } else {
            if (managedWrite != null) throw new IllegalArgumentException("Managed journal requires a managed writer");
            checkNotNull(writeCommitJournal, "writeCommitJournal must be selected explicitly");
        }
        artifactWorkReportSink = artifactWorkReportSink == null
                ? GenerationWorkReportSink.rejecting() : artifactWorkReportSink;
    }

    /** Factory for non-speculative mode (core dependencies only). */
    public static TaskStatusReceiverContext withoutSpeculation(
            QueryManager queryManager,
            CoordinatorTaskTracker taskTracker,
            WorkerManager workerManager,
            WriteCommitJournal writeCommitJournal) {
        return new TaskStatusReceiverContext(
                queryManager, taskTracker, workerManager, null, null, null,
                queryManager.getStateJournal(), null, null, null, null, writeCommitJournal,
                GenerationWorkReportSink.rejecting());
    }
}
