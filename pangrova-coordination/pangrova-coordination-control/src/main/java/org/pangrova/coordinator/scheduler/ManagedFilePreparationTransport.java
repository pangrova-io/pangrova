package org.pangrova.coordinator.scheduler;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.util.concurrent.CompletableFuture;

/** Private Worker transport for a durably issued managed FILE attempt and its exact drain. */
public interface ManagedFilePreparationTransport {
    SourcePreparationResult prepareManagedFile(PrepareStageImportRequest request, WorkerInfo worker);
    CompletableFuture<SchedulerCancelResult> recoverTaskDrain(TaskStateEvent issued);
}
