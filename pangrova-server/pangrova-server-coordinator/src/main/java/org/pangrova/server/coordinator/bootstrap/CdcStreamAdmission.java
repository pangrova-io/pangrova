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
            Predicate<StreamState> run, Runnable onProgress, boolean periodic) {
        Objects.requireNonNull(running);
        Objects.requireNonNull(eligible);
        Objects.requireNonNull(executor);
        Objects.requireNonNull(run);
        Objects.requireNonNull(onProgress);
        // Slots released by fast batches become available to the next pass.
        int remaining = availableBudget(running);
        if (running.isEmpty() || remaining == 0) return;

        // Only names are sorted, and only when a slot is available. Do not retain queued source
        // readers or old StreamState values for all the running streams across reconciler polls.
        var names = new ArrayList<>(running.keySet());
        names.sort(String::compareTo);
        int index = startAfterLast(names);
        for (int visited = 0; visited < names.size() && remaining > 0; visited++) {
            String name = names.get(index);
            index = index + 1 == names.size() ? 0 : index + 1;
            var state = running.get(name);
            if (!available(name, state, periodic) || !eligible.test(state)) continue;
            var slot = reserve(name, state, periodic);
            if (slot != null) {
                submit(executor, slot, state, run, onProgress);
                remaining--;
            }
        }
    }

    private void submit(Executor executor, Slot slot, StreamState state, Predicate<StreamState> run,
            Runnable onProgress) {
        try {
            executor.execute(() -> {
                boolean progressed = false;
                try {
                    progressed = run.test(state);
                } finally {
                    complete(slot, state, progressed);
                }
                // Only an actual successful nonempty batch requests another pass, after the local slot exits.
                if (progressed) onProgress.run();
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

    private synchronized int availableBudget(Map<String, StreamState> running) {
        // A changed or removed committed definition is not delayed by an earlier local observation.
        deferred.entrySet().removeIf(entry -> running.get(entry.getKey()) != entry.getValue().state());
        return parallelism - active.size();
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
        active.remove(slot.name, slot);
    }

    private synchronized void complete(Slot slot, StreamState state, boolean progressed) {
        if (active.remove(slot.name, slot) && !progressed) {
            deferred.put(slot.name, new Cooldown(state, monotonicNanos.getAsLong() + retryNanos));
        }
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
