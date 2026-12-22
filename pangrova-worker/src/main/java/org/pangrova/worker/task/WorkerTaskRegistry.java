package org.pangrova.worker.task;

import org.pangrova.worker.enums.TaskAdmissionReason;
import org.pangrova.worker.exception.TaskAdmissionException;
import org.pangrova.worker.task.state.TaskStateTransitions;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** Owns local task IDs and live execution records. Canonical admission receipts outlive this registry. */
final class WorkerTaskRegistry {
    private final int capacity;
    private final TaskLifecycleMetrics metrics;
    private volatile boolean admissionsClosed;
    private final AtomicLong sequence = new AtomicLong();
    private final ConcurrentHashMap<String, TaskInfo> owners = new ConcurrentHashMap<>();
    private final Map<String, TaskInfo> view = Collections.unmodifiableMap(owners);
    // Per-query ids of registered tasks that have not reached a terminal state. Both ends mutate
    // the entry under ConcurrentHashMap.compute so arming and releasing can never lose an id.
    private final ConcurrentHashMap<String, Set<String>> liveTasksByQuery = new ConcurrentHashMap<>();

    WorkerTaskRegistry(int capacity, TaskLifecycleMetrics metrics) {
        if (capacity < 1) throw new IllegalArgumentException("Task tracking capacity must be positive");
        this.capacity = capacity;
        this.metrics = java.util.Objects.requireNonNull(metrics, "metrics");
    }

    String nextId(String queryId) {
        return queryId + "-" + sequence.incrementAndGet();
    }

    synchronized void closeAdmissions() {
        admissionsClosed = true;
    }

    void requireCapacity() {
        if (admissionsClosed) {
            throw new TaskAdmissionException(TaskAdmissionReason.CLOSED, "Worker is draining");
        }
        if (owners.size() >= capacity) {
            throw new TaskAdmissionException(TaskAdmissionReason.CAPACITY,
                    "Task resource tracking limit reached: " + capacity);
        }
    }

    synchronized void register(TaskInfo info) {
        requireCapacity();
        insert(info);
        metrics.observeReceived();
    }

    /** A failed rollback must stay reachable even if another admission took the last free slot. */
    synchronized void retainForCleanup(TaskInfo info) {
        insert(info);
    }

    private void insert(TaskInfo info) {
        boolean armed = armLiveTask(info);
        TaskInfo previous = owners.putIfAbsent(info.taskId(), info);
        if (previous != null && previous != info) {
            if (armed) {
                releaseLiveTask(info);
            }
            throw new IllegalStateException("Task resource owner already exists: " + info.taskId());
        }
    }

    // Armed before the owner becomes visible so a concurrent terminal transition can never
    // release a task that was not yet counted as live. The running observation is recorded
    // outside compute so no metric call holds the map bin lock.
    private boolean armLiveTask(TaskInfo info) {
        if (TaskStateTransitions.isTerminal(info.getState())) {
            return false;
        }
        AtomicBoolean armed = new AtomicBoolean();
        liveTasksByQuery.compute(info.queryId(), (queryId, live) -> {
            Set<String> ids = live != null ? live : ConcurrentHashMap.newKeySet();
            armed.set(ids.add(info.taskId()));
            return ids;
        });
        if (armed.get() && info.claimRunningObservation()) {
            metrics.observeRunningStart();
        }
        return armed.get();
    }

    /** Releases one task's live membership; true when its query has no live task left. */
    boolean releaseLiveTask(TaskInfo info) {
        AtomicBoolean remaining = new AtomicBoolean();
        liveTasksByQuery.compute(info.queryId(), (queryId, live) -> {
            if (live == null) {
                return null;
            }
            live.remove(info.taskId());
            if (live.isEmpty()) {
                return null;
            }
            remaining.set(true);
            return live;
        });
        if (info.releaseRunningObservation()) {
            metrics.observeRunningEnd();
        }
        return !remaining.get();
    }

    boolean remove(TaskInfo info) {
        if (!owners.remove(info.taskId(), info)) return false;
        releaseLiveTask(info);
        info.cancelResultRelease();
        return true;
    }

    TaskInfo get(String taskId) { return owners.get(taskId); }
    Collection<TaskInfo> values() { return view.values(); }
    Set<Map.Entry<String, TaskInfo>> entries() { return view.entrySet(); }
}
