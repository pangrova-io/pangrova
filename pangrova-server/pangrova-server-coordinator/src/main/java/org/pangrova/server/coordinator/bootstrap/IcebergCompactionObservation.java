package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;

import java.util.Objects;
import java.util.UUID;

/**
 * Read-only observation point at the original Iceberg compaction settlement and publication boundaries.
 * The instance is supplied by the owning bootstrap; the default instance observes nothing, so no behavior
 * changes without an explicit observer. An observer may pause and be terminated, but it never creates
 * authority, receipts or a decision.
 */
@Internal
public final class IcebergCompactionObservation {
    @FunctionalInterface
    public interface Observer {
        void before(String point, UUID table, UUID run, long epoch, long ordinal, String evidence) throws Exception;
    }

    private static final IcebergCompactionObservation NONE = new IcebergCompactionObservation(null);

    private final Observer observer;

    private IcebergCompactionObservation(Observer observer) {
        this.observer = observer;
    }

    /** The only default: no observer is installed and no boundary is reported anywhere. */
    public static IcebergCompactionObservation none() {
        return NONE;
    }

    public static IcebergCompactionObservation of(Observer observer) {
        return observer == null ? NONE : new IcebergCompactionObservation(observer);
    }

    public boolean present() {
        return observer != null;
    }

    void beforeSettlement(UUID table, UUID run, long epoch, long ordinal, String evidence) {
        fire("settlement", table, run, epoch, ordinal, evidence);
    }

    void beforePublication(UUID table, UUID run, long epoch) {
        fire("publication", table, run, epoch, 0, "");
    }

    private void fire(String point, UUID table, UUID run, long epoch, long ordinal, String evidence) {
        if (observer == null) return;
        Objects.requireNonNull(table, "table");
        Objects.requireNonNull(run, "run");
        try {
            observer.before(point, table, run, epoch, ordinal, evidence == null ? "" : evidence);
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new IllegalStateException("Original Iceberg compaction observation failed", failure);
        }
    }
}
