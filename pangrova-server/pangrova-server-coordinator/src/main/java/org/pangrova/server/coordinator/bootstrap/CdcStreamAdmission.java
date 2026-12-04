package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.streaming.api.checkpoint.StreamState;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Bounds locally submitted CDC stream batches and gives every running definition a turn.
 * This is not a durable execution owner, a checkpoint, or proof that an issued task drained.
 */
final class CdcStreamAdmission {
    private final int parallelism;
    private final Map<String, Slot> active = new HashMap<>();
    private String lastOffered;

    CdcStreamAdmission(int parallelism) {
        if (parallelism <= 0) throw new IllegalArgumentException("CDC admission parallelism must be positive");
        this.parallelism = parallelism;
    }

    /**
     * Offer only definitions from this reconciler snapshot. The fixed pool cannot accumulate queued
     * definitions beyond the local capacity; an occupied stream is not admitted twice. A removed or
     * reconfigured definition is still fenced by the runtime before starting its actual batch.
     */
    void offer(Map<String, StreamState> running, Predicate<StreamState> eligible, Executor executor,
            Consumer<StreamState> run) {
        Objects.requireNonNull(running);
        Objects.requireNonNull(eligible);
        Objects.requireNonNull(executor);
        Objects.requireNonNull(run);
        // Slots released by fast batches become available to the next pass.
        int remaining = parallelism - activeCount();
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
            if (!available(name) || !eligible.test(state)) continue;
            var slot = reserve(name);
            if (slot != null) {
                submit(executor, slot, state, run);
                remaining--;
            }
        }
    }

    private void submit(Executor executor, Slot slot, StreamState state, Consumer<StreamState> run) {
        try {
            executor.execute(() -> {
                try {
                    run.accept(state);
                } finally {
                    release(slot);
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

    private synchronized boolean available(String name) {
        return active.size() < parallelism && !active.containsKey(name);
    }

    private synchronized Slot reserve(String name) {
        if (!available(name)) return null;
        var slot = new Slot(name);
        active.put(name, slot);
        lastOffered = name;
        return slot;
    }

    private synchronized void release(Slot slot) {
        active.remove(slot.name, slot);
    }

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
