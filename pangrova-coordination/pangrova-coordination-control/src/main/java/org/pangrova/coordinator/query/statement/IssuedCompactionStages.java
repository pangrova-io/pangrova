package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/** Shared original-task lookup only. It cannot choose a format, grant object access or publish a result. */
@Internal
public final class IssuedCompactionStages {
    @FunctionalInterface
    public interface Source {
        Dispatched live(CompactionStageLocator locator) throws IOException;
    }

    public record Dispatched(TaskStateEvent event, TaskRequest request) {}

    private final Source tasks;

    /** The existing durable Worker task authority, not a parallel stage store. */
    public IssuedCompactionStages(Source tasks) {
        this.tasks = Objects.requireNonNull(tasks);
    }

    public record Peer(String id, WorkerExecutionIdentity identity) {
        public Peer {
            if (id == null || id.isBlank() || identity == null) {
                throw new IllegalArgumentException("Invalid Worker peer");
            }
        }

        public Peer(String id, org.pangrova.protocol.v2.WorkerExecutionIdentity identity) {
            this(id, WorkerExecutionIdentity.from(identity));
        }
    }

    /** Reopen the exact live issuance from the independently authenticated and registered process. */
    public TaskRequest reopen(Peer authenticated, CompactionStageLocator ref) throws IOException {
        var original = tasks.live(ref);
        var event = original.event();
        if (!event.workerId().equals(authenticated.id())) {
            throw new IllegalStateException("Worker does not own the original stage");
        }
        var request = original.request();
        if (!event.context().eventId().equals(ref.attempt()) || !event.queryId().equals(ref.run().toString())
                || !event.taskId().equals(request.getAttempt().getTaskId())
                || !request.getAttempt().getWorkerExecutionIdentity().equals(authenticated.identity().toProto())
                || !ref.equals(CompactionStageLocator.of(request))
                || !Arrays.equals(event.issuance().admissionSeal(), CanonicalTaskAdmissionSeals.create(request)
                        .toByteArray())) {
            throw new IllegalStateException("Original stage request or Worker incarnation differs");
        }
        return request;
    }
}
