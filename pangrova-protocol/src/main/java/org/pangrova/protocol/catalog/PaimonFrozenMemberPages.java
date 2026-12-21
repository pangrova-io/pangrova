package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.function.BiFunction;

/**
 * The ordinal stream of an already frozen Paimon publication. This bounds resident
 * receipts, not the full SDK plan or the cumulative storage work authorized for a task.
 */
@Internal
public final class PaimonFrozenMemberPages {
    private PaimonFrozenMemberPages() {}

    /** Borrow complete ordinal pages under the original owner's checkpoint. */
    public static Iterator<CatalogObjectMembership.Receipt> open(long count,
            BiFunction<Long, Integer, List<CatalogObjectMembership.Receipt>> source, Runnable checkpoint) {
        return open(count, source, checkpoint, () -> {});
    }

    /** Check cancellation while consuming a buffered page without adding per-row remote owner calls. */
    public static Iterator<CatalogObjectMembership.Receipt> open(long count,
            BiFunction<Long, Integer, List<CatalogObjectMembership.Receipt>> source, Runnable pageCheckpoint,
            Runnable consumeCheckpoint) {
        if (count <= 0 || count > PaimonRetainedPublication.MAX_FROZEN_MEMBERS) {
            throw new IllegalArgumentException("Paimon frozen membership count exceeds its publication bounds");
        }
        Objects.requireNonNull(source);
        Objects.requireNonNull(pageCheckpoint);
        Objects.requireNonNull(consumeCheckpoint);
        return new Cursor(count, source, pageCheckpoint, consumeCheckpoint);
    }

    private static final class Cursor implements Iterator<CatalogObjectMembership.Receipt> {
        private final long count;
        private final BiFunction<Long, Integer, List<CatalogObjectMembership.Receipt>> source;
        private final Runnable pageCheckpoint;
        private final Runnable consumeCheckpoint;
        private Iterator<CatalogObjectMembership.Receipt> page = List.<CatalogObjectMembership.Receipt>of().iterator();
        private long fetched;
        private boolean failed;

        private Cursor(long count, BiFunction<Long, Integer, List<CatalogObjectMembership.Receipt>> source,
                Runnable pageCheckpoint, Runnable consumeCheckpoint) {
            this.count = count;
            this.source = source;
            this.pageCheckpoint = pageCheckpoint;
            this.consumeCheckpoint = consumeCheckpoint;
        }

        @Override public boolean hasNext() {
            if (failed) throw new IllegalStateException("Paimon frozen membership cursor failed");
            if (page.hasNext()) return true;
            if (fetched == count) return false;
            int limit = (int) Math.min(count - fetched, PaimonRetainedFileRead.MAX_BATCH);
            try {
                pageCheckpoint.run();
                var rows = source.apply(fetched, limit);
                pageCheckpoint.run();
                if (rows.size() != limit) {
                    throw new IllegalStateException("Paimon original membership page is incomplete or oversized");
                }
                page = List.copyOf(rows).iterator();
                fetched += limit;
                return true;
            } catch (RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        @Override public CatalogObjectMembership.Receipt next() {
            if (!hasNext()) throw new NoSuchElementException();
            try {
                consumeCheckpoint.run();
                var receipt = page.next();
                if (!page.hasNext()) page = List.<CatalogObjectMembership.Receipt>of().iterator();
                return receipt;
            } catch (RuntimeException | Error failure) {
                failed = true;
                page = List.<CatalogObjectMembership.Receipt>of().iterator();
                throw failure;
            }
        }
    }
}
