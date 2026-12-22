package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.function.Supplier;

/** Short-lived exact Coordinator planning scope for the authenticated reverse lookup, not a durable grant. */
@Internal
public final class LanceRecordedPlanningRuns {
    private record Active(LanceRecordedPlanningCommand original,
            Supplier<LanceRecordedPlanningSourceEndpoint.Assignment>
            resolveOriginal, Runnable requireCurrent) {}

    private final ConcurrentHashMap<UUID, Active> active = new ConcurrentHashMap<>();
    private final Semaphore permits;

    /** The existing admitted distributed deployment supplies its finite concurrent-run capacity. */
    public LanceRecordedPlanningRuns(int maximumRuns) {
        if (maximumRuns <= 0) throw new IllegalArgumentException("Lance planning requires bounded run capacity");
        permits = new Semaphore(maximumRuns);
    }

    /** Attaches one locally live exact scope; the backing journal is independently rechecked at each lookup. */
    public Lease hold(LanceRecordedPlanningCommand command,
            Supplier<LanceRecordedPlanningSourceEndpoint.Assignment> original, Runnable current) {
        Objects.requireNonNull(command);
        Objects.requireNonNull(original);
        Objects.requireNonNull(current).run();
        var owned = new Active(command, original, current);
        if (!permits.tryAcquire()) throw new IllegalStateException("Lance planning run capacity reached");
        if (active.putIfAbsent(command.run(), owned) != null) {
            permits.release();
            throw new IllegalStateException("Original Lance planning run already has a live Coordinator scope");
        }
        return new Lease(owned);
    }

    /** Hosts only the exact run and scope that the current Coordinator is still preparing. */
    public LanceRecordedPlanningSourceEndpoint.Assignment requireOriginal(LanceRecordedPlanningCommand command) {
        var run = active.get(command.run());
        if (run == null || !run.original().equals(command)) {
            throw new IllegalStateException("No exact live Lance planning scope");
        }
        run.requireCurrent().run();
        var original = Objects.requireNonNull(run.resolveOriginal().get());
        if (active.get(command.run()) != run) {
            throw new IllegalStateException("Original Lance planning scope retired during lookup");
        }
        return original;
    }

    /** Ties reverse lookup to the call that is still holding the original plan lease. */
    public final class Lease implements AutoCloseable {
        private final Active owner;

        private Lease(Active owner) { this.owner = owner; }

        @Override public void close() {
            if (active.remove(owner.original().run(), owner)) permits.release();
        }
    }
}
