package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Read-only observation point at the original Iceberg compaction settlement and publication boundaries.
 * No behavior changes while no observer is installed; an observer may pause and be terminated, but it
 * never creates authority, receipts or a decision.
 */
@Internal
public final class IcebergCompactionObservation {
    @FunctionalInterface
    public interface Observer {
        void before(String point, UUID table, UUID run, long epoch, long ordinal, String evidence) throws Exception;
    }

    private static final AtomicReference<Observer> OBSERVER = new AtomicReference<>();

    private IcebergCompactionObservation() {}

    public static void observe(Observer observer) {
        if (!OBSERVER.compareAndSet(null, Objects.requireNonNull(observer, "observer"))) {
            throw new IllegalStateException("An original Iceberg compaction observer is already installed");
        }
    }

    static void beforeSettlement(UUID table, UUID run, long epoch, long ordinal, String evidence) {
        fire("settlement", table, run, epoch, ordinal, evidence);
    }

    static void beforePublication(UUID table, UUID run, long epoch) {
        fire("publication", table, run, epoch, 0, "");
    }

    private static void fire(String point, UUID table, UUID run, long epoch, long ordinal, String evidence) {
        var observer = OBSERVER.get();
        if (observer == null) return;
        try {
            observer.before(point, table, run, epoch, ordinal, evidence == null ? "" : evidence);
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Original Iceberg compaction observation failed", failure);
        }
    }
}
