package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

/**
 * Ensures MetaServer holds the original source-task selection records for one
 * exact canonical network task before the Coordinator dispatches it. A
 * production implementation drives the original SourceAuthority task/frame
 * actions with externally provisioned source, subject, qualification and
 * provider prerequisites; it must never synthesize or bypass those records.
 */
@FunctionalInterface
interface CoordinatorMetaTaskSelectionRegistrar {
    void ensureOriginalTaskSelection(CoordinatorMetaRuntime runtime, SubmitTaskRequest exactRequest,
            TaskAdmissionSealRequest canonicalSeal, WorkerInfo worker);
}
