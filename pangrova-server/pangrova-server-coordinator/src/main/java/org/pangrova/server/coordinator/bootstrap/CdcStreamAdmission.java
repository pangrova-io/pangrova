package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.streaming.api.checkpoint.StreamState;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * Bounds locally submitted CDC stream batches and gives every running definition a turn.
 * This is not a durable execution owner, a checkpoint, or proof that an issued task drained.
 */
final class CdcStreamAdmission {
    private final int parallelism;
    private final Map<String, Slot> active = new HashMap<>();
    private final Map<String, Cooldown> deferred = new HashMap<>();
    private final long retryNanos;
    private final LongSupplier monotonicNanos;
    private String lastOffered;
    private Map<String, StreamState> sweepSnapshot;
    private List<String> sweepNames = List.of();
    private int sweepIndex;
    private int sweepRemaining;
    private boolean sweepPeriodic;
    private boolean restartRequested;

    CdcStreamAdmission(int parallelism, Duration idleRetry) {
        this(parallelism, idleRetry, System::nanoTime);
    }

    CdcStreamAdmission(int parallelism, Duration idleRetry, LongSupplier monotonicNanos) {
        if (parallelism <= 0 || idleRetry.isZero() || idleRetry.isNegative()) {
            throw new IllegalArgumentException("CDC admission limits must be positive");
        }
        this.parallelism = parallelism;
        this.retryNanos = idleRetry.toNanos();
        this.monotonicNanos = Objects.requireNonNull(monotonicNanos);
    }

    /**
     * Offer only definitions from this reconciler snapshot. The fixed pool cannot accumulate queued
     * definitions beyond the local capacity; an occupied stream is not admitted twice. A removed or
     * reconfigured definition is still fenced by the runtime before starting its actual batch.
     */
    void offer(Map<String, StreamState> running, Predicate<StreamState> eligible, Executor executor,
            Predicate<StreamState> run, Runnable requestPass, boolean periodic) {
        Objects.requireNonNull(running);
        Objects.requireNonNull(eligible);
        Objects.requireNonNull(executor);
        Objects.requireNonNull(run);
        Objects.requireNonNull(requestPass);
        // This is the one committed immutable feed snapshot. Reserve a finite
        // sweep even when all slots are occupied, so their eventual release
        // can continue the as-yet-unvisited definitions without a timer.
        int remaining = prepareSweep(running, periodic);
        while (remaining > 0) {
            var visit = nextVisit();
            if (visit == null) break;
            var state = running.get(visit.name());
            if (!available(visit.name(), state, visit.periodic()) || !eligible.test(state)) continue;
            var slot = reserve(visit.name(), state, visit.periodic());
            if (slot != null) {
                // Cursor and finite visit bound are committed before submitting;
                // even an inline executor cannot refill this invocation's budget.
                remaining--;
                submit(executor, slot, state, run, requestPass);
            }
        }
        // A nonempty completion during this sweep can request one new sweep
        // after the final unvisited (possibly ineligible) definition is examined.
        if (readyForRestart()) requestPass.run();
    }

    private record Visit(String name, boolean periodic) {}

    private synchronized int prepareSweep(Map<String, StreamState> running, boolean periodic) {
        boolean changed = sweepSnapshot != running;
        if (changed) {
            // The JDBC feed publishes immutable snapshots only on committed
            // definition changes. Do not sort or retain another full key list
            // on every completed data batch.
            deferred.entrySet().removeIf(entry -> running.get(entry.getKey()) != entry.getValue().state());
            var ordered = new ArrayList<>(running.keySet());
            ordered.sort(String::compareTo);
            sweepNames = List.copyOf(ordered);
            sweepSnapshot = running;
            sweepRemaining = 0;
            restartRequested = false;
        }
        if (sweepRemaining == 0 && !sweepNames.isEmpty() && (changed || periodic || restartRequested)) {
            sweepIndex = startAfterLast(sweepNames);
            sweepRemaining = sweepNames.size();
            sweepPeriodic = periodic;
            restartRequested = false;
        } else if (periodic) {
            // The timer may arrive halfway through a hinted finite pass. It
            // can admit an unvisited idle peer, but cannot rewind the cursor.
            sweepPeriodic = true;
        }
        return parallelism - active.size();
    }

    private synchronized Visit nextVisit() {
        if (sweepRemaining == 0) return null;
        var visit = new Visit(sweepNames.get(sweepIndex), sweepPeriodic);
        sweepIndex = sweepIndex + 1 == sweepNames.size() ? 0 : sweepIndex + 1;
        sweepRemaining--;
        return visit;
    }

    private void submit(Executor executor, Slot slot, StreamState state, Predicate<StreamState> run,
            Runnable requestPass) {
        try {
            executor.execute(() -> {
                boolean progressed = false;
                try {
                    progressed = run.test(state);
                } finally {
                    // Release this exact local owner before requesting a coalesced pass. A
                    // successful nonempty batch may start more work; an idle batch can only
                    // continue the finite unvisited remainder of the current sweep.
                    if (complete(slot, state, progressed)) requestPass.run();
                }
            });
        } catch (RuntimeException | Error rejected) {
            // If submission did not happen, do not leave the stream marked active. Only this
            // exact local reservation is released; it cannot retire a later reservation.
            release(slot);
            throw rejected;
        }
    }

    private synchronized int startAfterLast(List<String> names) {
        if (lastOffered == null) return 0;
        int found = Collections.binarySearch(names, lastOffered);
        int start = found < 0 ? -found - 1 : found + 1;
        return start == names.size() ? 0 : start;
    }

    private synchronized boolean available(String name, StreamState state, boolean periodic) {
        var cooldown = deferred.get(name);
        return active.size() < parallelism && !active.containsKey(name)
                && (periodic || cooldown == null || cooldown.state() != state
                    || monotonicNanos.getAsLong() - cooldown.retryAtNanos() >= 0);
    }

    private synchronized Slot reserve(String name, StreamState state, boolean periodic) {
        if (!available(name, state, periodic)) return null;
        var slot = new Slot(name);
        active.put(name, slot);
        deferred.remove(name);
        lastOffered = name;
        return slot;
    }

    private synchronized void release(Slot slot) {
        if (active.remove(slot.name, slot)) restartRequested = true;
    }

    private synchronized boolean readyForRestart() {
        return sweepRemaining == 0 && restartRequested && !sweepNames.isEmpty() && active.size() < parallelism;
    }

    private synchronized boolean complete(Slot slot, StreamState state, boolean progressed) {
        if (!active.remove(slot.name, slot)) return false;
        if (progressed) {
            restartRequested = true;
        } else {
            deferred.put(slot.name, new Cooldown(state, monotonicNanos.getAsLong() + retryNanos));
        }
        // Do not turn a stale idle-continuation hint into a fresh sweep. Only
        // the timer, changed snapshot, or actual nonempty progress grants one.
        return restartRequested || sweepRemaining > 0;
    }

    private record Cooldown(StreamState state, long retryAtNanos) {}

    synchronized int activeCount() {
        return active.size();
    }

    /** Identity is this local scheduling reservation, not a source or physical execution ID. */
    private static final class Slot {
        private final String name;

        Slot(String name) {
            this.name = name;
        }
    }
}
