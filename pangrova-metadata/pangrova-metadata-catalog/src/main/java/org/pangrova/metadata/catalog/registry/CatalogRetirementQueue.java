package org.pangrova.metadata.catalog.registry;

import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Owns unleased, obsolete local handles until provider shutdown has completed. */
@ThreadSafe
final class CatalogRetirementQueue {

    private static final Logger LOG = LoggerFactory.getLogger(CatalogRetirementQueue.class);
    private static final int MAX_RETRIES_PER_PASS = 32;
    private final Map<CatalogHandle, Retirement> outstanding = new IdentityHashMap<>();
    // Insertion order prevents permanently failing handles from starving subsequent retirements.
    private final Set<Retirement> waiting = new LinkedHashSet<>();

    synchronized void enqueue(CatalogHandle handle) {
        if (!outstanding.containsKey(handle)) {
            var retirement = new Retirement(handle);
            outstanding.put(handle, retirement);
            waiting.add(retirement);
        }
    }

    /** Claims the exact object once and calls its provider outside the queue lock. */
    RuntimeException tryClose(CatalogHandle handle) {
        Retirement retirement;
        synchronized (this) {
            retirement = outstanding.get(handle);
            if (retirement == null || !waiting.remove(retirement)) return null;
        }
        boolean closed = false;
        try {
            handle.shutdown();
            closed = true;
            return null;
        } catch (RuntimeException failure) {
            var descriptor = handle.getDescriptor();
            LOG.warn("event=catalog_handle_retirement_failed catalog={} incarnation={} revision={}",
                    descriptor.name(), descriptor.incarnationId(), descriptor.revision(), failure);
            return failure;
        } finally {
            synchronized (this) {
                if (closed) {
                    outstanding.remove(handle);
                } else {
                    waiting.add(retirement);
                }
            }
        }
    }

    /** Each normal pass tries a bounded FIFO snapshot, at most once per handle. */
    void retryPending() {
        snapshot(MAX_RETRIES_PER_PASS).forEach(this::tryClose);
    }

    /** Attempts all queued handles once on shutdown, retaining and reporting ordinary errors. */
    void closePending() {
        RuntimeException failure = null;
        for (CatalogHandle handle : snapshot(Integer.MAX_VALUE)) {
            RuntimeException next = tryClose(handle);
            if (next != null) {
                if (failure == null) {
                    failure = next;
                } else if (failure != next) {
                    failure.addSuppressed(next);
                }
            }
        }
        if (failure != null) throw failure;
        if (size() != 0) {
            throw new IllegalStateException("Catalog handle retirement is still in progress");
        }
    }

    private synchronized List<CatalogHandle> snapshot(int limit) {
        return waiting.stream().limit(limit).map(retirement -> retirement.handle).toList();
    }

    synchronized int size() {
        return outstanding.size();
    }

    // Entry equality is object identity, even if a provider defines CatalogHandle.equals.
    private static final class Retirement {
        private final CatalogHandle handle;

        private Retirement(CatalogHandle handle) {
            this.handle = handle;
        }
    }
}
