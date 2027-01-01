package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * One local transport entry per original Meta source partition. Only the source authority stores
 * the admitted plan and physical terminal. An incomplete registration never authorizes a send.
 */
final class CoordinatorBlobTaskSelection {
    record Original(TaskStateEvent event, TaskAdmissionSealRequest seal, MetaLanceInsert lease) {}

    private static final class Entry {
        final Original original;
        final AtomicBoolean sent = new AtomicBoolean();

        Entry(Original original) {
            this.original = original;
        }
    }

    private static final class Batch {
        final Map<String, Entry> tasks;
        volatile boolean registered;

        Batch(List<Original> originals) {
            if (originals.isEmpty() || originals.size() > OriginalArrowInputTaskPlan.Partition.MAX_COUNT) {
                throw new IllegalArgumentException("Invalid original Blob cohort");
            }
            var first = originals.get(0);
            for (var original : originals) {
                if (original.lease() != first.lease() || !original.event().queryId().equals(first.event().queryId())) {
                    throw new SecurityException("Mixed original Blob write authorities");
                }
            }
            tasks = originals.stream().collect(Collectors.toUnmodifiableMap(item -> item.event().taskId(), Entry::new));
        }
    }

    private final Map<String, Batch> batches = new ConcurrentHashMap<>();

    void reserve(List<Original> originals, Consumer<Original> register) {
        var batch = new Batch(originals);
        String query = originals.get(0).event().queryId();
        if (batches.putIfAbsent(query, batch) != null) {
            throw new IllegalStateException("Blob issuance already started for this execution");
        }
        // Keep the exclusion even when an operation times out or its outcome is unknown.
        originals.forEach(register);
        batch.registered = true;
    }

    void dispatch(TaskAdmissionSealRequest seal, WorkerInfo worker, MetaLanceInsert lease) {
        var attempt = seal.getAttempt();
        var batch = batches.get(attempt.getQueryOrJobId());
        var entry = batch == null ? null : batch.tasks.get(attempt.getTaskId());
        if (entry == null || !batch.registered || !entry.original.seal().equals(seal)
                || entry.original.lease() != lease) {
            throw new SecurityException("Missing original Blob source registration");
        }
        var event = entry.original.event();
        if (!event.workerId().equals(worker.workerId()) || !event.issuance().workerHost().equals(worker.host())
                || event.issuance().workerHttpPort() != worker.httpPort()
                || batches.get(event.queryId()) != batch || !entry.sent.compareAndSet(false, true)) {
            throw new SecurityException("Blob dispatch changed or was already consumed");
        }
    }

    boolean terminal(TaskStateEvent event) {
        var batch = batches.get(event.queryId());
        if (batch == null) return false;
        var entry = batch.tasks.get(event.taskId());
        if (entry == null || !entry.sent.get()) throw new SecurityException("No original dispatched Blob task");
        var issued = entry.original.event();
        CoordinatorReadTaskWindows.requireTerminal(event, entry.original.seal(), issued.workerId(), issued.stageId());
        return true;
    }

    void retire(String query) {
        batches.remove(query);
    }
}
