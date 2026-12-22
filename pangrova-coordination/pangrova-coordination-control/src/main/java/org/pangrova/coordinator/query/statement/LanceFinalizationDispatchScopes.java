package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance.Settlement;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalPublication;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongFunction;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

/** Bounded local owner of reverse lookups while an already durable finalization is being dispatched. */
@Internal
final class LanceFinalizationDispatchScopes {
    record Original(LanceCompactionAuthority authority, FinalizationDispatch dispatch,
            TaskAdmissionSealRequest seal, Runnable requireCurrent, ReceiptPages receipts,
            FinalPublication publication) {
        Original {
            Objects.requireNonNull(authority);
            Objects.requireNonNull(dispatch);
            Objects.requireNonNull(seal);
            Objects.requireNonNull(requireCurrent);
            Objects.requireNonNull(receipts);
            Objects.requireNonNull(publication);
        }
    }

    /** One forward traversal per dispatch, with only the most recent reply retained for retries. */
    static final class ReceiptPages {
        private final LongFunction<Optional<Settlement>> next;
        private long lastOrdinal = -1;
        private Optional<Settlement> last = Optional.empty();
        private boolean failed;

        ReceiptPages(LongFunction<Optional<Settlement>> next) {
            this.next = Objects.requireNonNull(next);
        }

        synchronized Optional<Settlement> read(long ordinal, Runnable requireActive) {
            requireActive.run();
            if (failed) throw new IllegalStateException("Compaction receipt dispatch cannot be resumed");
            if (ordinal < 0) throw new IllegalArgumentException("Compaction receipt ordinal must be nonnegative");
            if (ordinal == lastOrdinal) return last;
            if (lastOrdinal == Long.MAX_VALUE || ordinal != lastOrdinal + 1
                    || (lastOrdinal >= 0 && last.isEmpty())) {
                throw new IllegalArgumentException("Compaction receipts must be read in order");
            }
            try {
                var page = Objects.requireNonNull(next.apply(ordinal));
                requireActive.run();
                lastOrdinal = ordinal;
                last = page;
                return page;
            } catch (RuntimeException | Error failure) {
                failed = true;
                last = Optional.empty();
                throw failure;
            }
        }
    }

    private final ConcurrentHashMap<LanceCompactionFinalCommand, Original> active = new ConcurrentHashMap<>();
    private final Semaphore capacity;
    private final Clock clock;

    LanceFinalizationDispatchScopes(int maximum, Clock clock) {
        if (maximum <= 0) throw new IllegalArgumentException("Finalization dispatch scope must be bounded");
        capacity = new Semaphore(maximum);
        this.clock = Objects.requireNonNull(clock);
    }

    Lease hold(LanceCompactionFinalCommand locator, Original original) {
        original.requireCurrent().run();
        if (!capacity.tryAcquire()) throw new IllegalStateException("Lance finalization dispatch capacity reached");
        if (active.putIfAbsent(locator, original) != null) {
            capacity.release();
            throw new IllegalStateException("The original Lance finalization dispatch is already live");
        }
        return new Lease(locator, original);
    }

    void requireActive(LanceCompactionFinalCommand locator, Original original) {
        if (active.get(locator) != original || clock.millis() >= original.seal().getDeadlineEpochMs()) {
            throw new IllegalStateException("Original Lance finalization dispatch is no longer live");
        }
        original.requireCurrent().run();
    }

    Original reopen(LanceCompactionFinalCommand locator) {
        var original = active.get(locator);
        if (original == null) throw new IllegalStateException("No exact original Lance finalization dispatch");
        requireActive(locator, original);
        return original;
    }

    final class Lease implements AutoCloseable {
        private final LanceCompactionFinalCommand locator;
        private final Original original;

        private Lease(LanceCompactionFinalCommand locator, Original original) {
            this.locator = locator;
            this.original = original;
        }

        @Override
        public void close() {
            if (active.remove(locator, original)) capacity.release();
        }
    }
}
