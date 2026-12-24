package org.pangrova.coordinator.feature;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.access.FileSpaceAccessService.StageHeadScope;
import org.pangrova.file.api.access.StageObjectRetention.Challenge;
import org.pangrova.file.api.access.StageObjectRetention.JoinedWindow;
import org.pangrova.file.api.access.StageObjectRetention.Window;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.function.LongSupplier;

/** Caches bytes only. The authority owner reauthorizes every hit independently. */
final class DatasetMediaRangeCache {
    static final int TOTAL_BYTES = 4 * 1024 * 1024;
    static final int TENANT_BYTES = 512 * 1024;
    private static final int ENTRY_OVERHEAD_BYTES = 1024;
    private static final float LRU_LOAD_FACTOR = 0.75f;
    private static final long TTL_NANOS = Duration.ofSeconds(30).toNanos();

    record Identity(String tenant, String principal, String datasetManifest, String mediaRoot) {}

    record Key(Identity identity, StageHeadScope stage, String memberId, Challenge object, Window interval) {}

    /** Only the same original authorization owner may supply or consume cached bytes. */
    interface Backend {
        Stored store(JoinedWindow exact) throws IOException;
    }

    interface Stored {
        JoinedWindow read() throws IOException;
        void discard() throws IOException;
    }

    private record MemoryWindow(JoinedWindow exact) implements Stored {
        @Override public JoinedWindow read() { return exact; }
        @Override public void discard() { /* Immutable in-process bytes become unreachable. */ }
    }

    // The authoritative digest never originates from the external backing storage.
    private static final class Entry {
        private final Stored bytes;
        private final String windowSha256;
        private final int weight;
        private final long insertedAt;
        // All lifecycle state is guarded by the original cache monitor.
        private int readers;
        private boolean retired;

        private Entry(Stored bytes, String windowSha256, int weight, long insertedAt) {
            this.bytes = bytes;
            this.windowSha256 = windowSha256;
            this.weight = weight;
            this.insertedAt = insertedAt;
        }
    }

    private final LongSupplier ticks;
    private final int totalBudget;
    private final int tenantBudget;
    private final Backend backend;
    private final boolean externalBacking;
    private final LinkedHashMap<Key, Entry> entries = new LinkedHashMap<>(16, LRU_LOAD_FACTOR, true);
    private final HashMap<String, Integer> tenantWeights = new HashMap<>();
    private int used;

    DatasetMediaRangeCache() {
        this(System::nanoTime, TOTAL_BYTES, TENANT_BYTES);
    }

    DatasetMediaRangeCache(LongSupplier ticks, int totalBudget, int tenantBudget) {
        this(ticks, totalBudget, tenantBudget, MemoryWindow::new, false);
    }

    DatasetMediaRangeCache(LongSupplier ticks, int totalBudget, int tenantBudget, Backend backend) {
        this(ticks, totalBudget, tenantBudget, backend, true);
    }

    private DatasetMediaRangeCache(LongSupplier ticks, int totalBudget, int tenantBudget, Backend backend,
            boolean externalBacking) {
        if (tenantBudget <= 0 || totalBudget < tenantBudget) {
            throw new IllegalArgumentException("Invalid retained Dataset media cache budgets");
        }
        this.ticks = ticks;
        this.totalBudget = totalBudget;
        this.tenantBudget = tenantBudget;
        this.backend = java.util.Objects.requireNonNull(backend);
        this.externalBacking = externalBacking;
    }

    JoinedWindow get(Key key) {
        Entry entry;
        Entry disposable = null;
        boolean acquired = false;
        synchronized (this) {
            entry = entries.get(key);
            if (entry == null) {
                return null;
            }
            if (expired(entry)) {
                disposable = retire(key, entry);
            } else {
                entry.readers++;
                acquired = true;
            }
        }
        if (disposable != null) {
            discard(key, disposable);
        }
        if (!acquired) {
            return null;
        }

        JoinedWindow actual = null;
        try {
            // A slow backing read must not hold the shared cache monitor.
            var observed = entry.bytes.read();
            if (observed != null) {
                var exact = observed.require(key.object(), key.interval());
                if (Sha256Digests.equalSha256(entry.windowSha256, exact.windowSha256())) {
                    actual = exact;
                }
            }
        } catch (IOException | IllegalArgumentException unavailable) {
            // The only fallback remains the caller's freshly authorized exact Worker request.
        } finally {
            synchronized (this) {
                if (actual == null || entry.retired || expired(entry)) {
                    actual = null;
                    retire(key, entry);
                }
                entry.readers--;
                disposable = entry.retired && entry.readers == 0 ? entry : null;
            }
            if (disposable != null) {
                discard(key, disposable);
            }
        }
        return actual;
    }

    private boolean expired(Entry entry) {
        return ticks.getAsLong() - entry.insertedAt >= TTL_NANOS;
    }

    synchronized void put(Key key, JoinedWindow transfer) {
        put(key, transfer, () -> {});
    }

    synchronized void put(Key key, JoinedWindow transfer, Runnable requireGrantLive) {
        put(key, transfer, requireGrantLive, () -> {});
    }

    synchronized void put(Key key, JoinedWindow transfer, Runnable requireGrantLive,
            Runnable requireOriginalAuthority) {
        var exact = transfer.require(key.object(), key.interval());
        requireGrantLive.run();
        int weight = key.interval().length() + ENTRY_OVERHEAD_BYTES;
        if (weight > tenantBudget) {
            return;
        }
        String tenant = key.identity().tenant();
        remove(key);
        // Select victims before updating counters; the budget is exact under the short lock.
        while (tenantWeights.getOrDefault(tenant, 0) > tenantBudget - weight) {
            var victim = entries.keySet().stream().filter(item -> item.identity().tenant().equals(tenant))
                    .findFirst().orElse(null);
            if (victim == null) {
                return;
            }
            remove(victim);
        }
        while (used > totalBudget - weight) {
            if (entries.isEmpty()) {
                return;
            }
            remove(entries.keySet().iterator().next());
        }
        Stored stored;
        try {
            stored = backend.store(exact);
        } catch (IOException unavailable) {
            // A valid source read still succeeds only within the same live grant.
            // An incomplete replica is never visible.
            finishBacking(requireGrantLive, requireOriginalAuthority);
            return;
        }
        if (stored == null) {
            finishBacking(requireGrantLive, requireOriginalAuthority);
            return;
        }
        try {
            finishBacking(requireGrantLive, requireOriginalAuthority);
        } catch (RuntimeException expired) {
            try {
                stored.discard();
            } catch (IOException cleanup) {
                expired.addSuppressed(cleanup);
            }
            throw expired;
        }
        entries.put(key, new Entry(stored, exact.windowSha256(), weight, ticks.getAsLong()));
        used += weight;
        tenantWeights.merge(tenant, weight, Integer::sum);
    }

    private void finishBacking(Runnable requireGrantLive, Runnable requireOriginalAuthority) {
        requireGrantLive.run();
        if (externalBacking) {
            requireOriginalAuthority.run();
            requireGrantLive.run();
        }
    }

    private void remove(Key key) {
        var entry = entries.get(key);
        if (entry != null) {
            var disposable = retire(key, entry);
            if (disposable != null) {
                discard(key, disposable);
            }
        }
    }

    // Called with the monitor held. Retired entries remain charged until the last read drains and
    // disposal succeeds. They cannot be reused, even if the same key has since been inserted.
    private Entry retire(Key key, Entry entry) {
        if (entry.retired) {
            return null;
        }
        entries.remove(key, entry);
        entry.retired = true;
        return entry.readers == 0 ? entry : null;
    }

    private void discard(Key key, Entry entry) {
        try {
            entry.bytes.discard();
        } catch (IOException unavailable) {
            // Unknown physical disposal must not free capacity. A failed reference removal also
            // disables further backing writes. No retired bytes are eligible for a cache hit.
            return;
        }
        synchronized (this) {
            used -= entry.weight;
            tenantWeights.compute(key.identity().tenant(),
                    (tenant, amount) -> amount == entry.weight ? null : amount - entry.weight);
        }
    }
}
