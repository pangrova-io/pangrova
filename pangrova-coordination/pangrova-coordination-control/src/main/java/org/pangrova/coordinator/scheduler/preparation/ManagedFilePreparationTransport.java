package org.pangrova.coordinator.scheduler.preparation;

import org.pangrova.coordinator.scheduler.SchedulerCancelResult;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.v2.SourcePreparationResult;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/** Private Worker transport for a durably issued managed FILE attempt and its exact drain. */
public interface ManagedFilePreparationTransport {
    /**
     * Exact private task transport endpoint, not a scheduling capability or admission grant.
     * Production selection still starts from the current admitted Worker snapshot.
     */
    record Target(String workerId, String host, int copyTaskTlsPort,
                  WorkerExecutionIdentity workerExecutionIdentity) {
        private static final int MAX_TCP_PORT = 65535;
        private static final int MAX_TEXT_CHARS = 1024;

        public Target {
            Objects.requireNonNull(workerExecutionIdentity);
            if (!validText(workerId) || !validText(host) || copyTaskTlsPort <= 0
                    || copyTaskTlsPort > MAX_TCP_PORT) {
                throw new IllegalArgumentException(
                        "Managed FILE preparation requires an exact private Worker endpoint");
            }
        }

        /** Projects only the private route of the already selected current Worker. */
        public static Target from(WorkerInfo worker) {
            Objects.requireNonNull(worker);
            return new Target(worker.workerId(), worker.host(), worker.copyTaskTlsPort(),
                    worker.workerExecutionIdentity());
        }

        private static boolean validText(String value) {
            return value != null && !value.isBlank() && value.length() <= MAX_TEXT_CHARS
                    && value.codePoints().noneMatch(Character::isISOControl);
        }
    }

    SourcePreparationResult prepareManagedFile(PrepareStageImportRequest request, Target target);
    CompletableFuture<SchedulerCancelResult> recoverTaskDrain(TaskStateEvent issued);
}
