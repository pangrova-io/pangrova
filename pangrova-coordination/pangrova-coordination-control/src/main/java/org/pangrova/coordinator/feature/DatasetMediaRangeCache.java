package org.pangrova.coordinator.feature;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.access.FileSpaceAccessService.StageHeadScope;
import org.pangrova.file.api.access.StageObjectRetention.Challenge;
import org.pangrova.file.api.access.StageObjectRetention.JoinedWindow;
import org.pangrova.file.api.access.StageObjectRetention.Window;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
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

    record Lookup(JoinedWindow bytes, boolean externalIo) {}

    /** Only the same original authorization owner may supply or consume cached bytes. */
    interface Backend {
        // A null result guarantees no retained backing bytes. An exception may leave an
        // unknown physical outcome and must never silently release its reserved capacity.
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
    private final HashSet<Key> pending = new HashSet<>();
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
        return lookup(key).bytes();
    }

    Lookup lookup(Key key) {
        Entry entry;
        Entry disposable = null;
        boolean acquired = false;
        synchronized (this) {
            entry = entries.get(key);
            if (entry == null) {
                return new Lookup(null, false);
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
            return new Lookup(null, externalBacking && disposable != null);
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
        return new Lookup(actual, externalBacking);
    }

    private boolean expired(Entry entry) {
        return ticks.getAsLong() - entry.insertedAt >= TTL_NANOS;
    }

    void put(Key key, JoinedWindow transfer) {
        put(key, transfer, () -> {});
    }

    void put(Key key, JoinedWindow transfer, Runnable requireGrantLive) {
        put(key, transfer, requireGrantLive, () -> {});
    }

    void put(Key key, JoinedWindow transfer, Runnable requireGrantLive,
            Runnable requireOriginalAuthority) {
        var exact = transfer.require(key.object(), key.interval());
        requireGrantLive.run();
        int weight = key.interval().length() + ENTRY_OVERHEAD_BYTES;
        if (weight > tenantBudget) {
            return;
        }
        Long reservedAt = reserve(key, exact.windowSha256(), weight, requireGrantLive, requireOriginalAuthority);
        if (reservedAt == null) {
            return;
        }
        try {
            Stored stored;
            try {
                stored = backend.store(exact);
            } catch (IOException unavailable) {
                // The attempt has unknown physical outcome; no new handle is eligible and
                // its capacity remains charged. Return only under the original live authority.
                finishBacking(requireGrantLive, requireOriginalAuthority);
                return;
            }
            if (stored == null) {
                releaseWeight(key, weight);
                finishBacking(requireGrantLive, requireOriginalAuthority);
                return;
            }

            var entry = new Entry(stored, exact.windowSha256(), weight, reservedAt);
            try {
                finishBacking(requireGrantLive, requireOriginalAuthority);
                synchronized (this) {
                    if (!expired(entry)) {
                        entries.put(key, entry);
                        return;
                    }
                }
            } catch (RuntimeException | Error failure) {
                var cleanup = discard(key, entry);
                if (cleanup != null) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }

            // The replica itself expired before becoming eligible. Its disposal may also
            // block; recheck the original grant and authority before returning source bytes.
            discard(key, entry);
            finishBacking(requireGrantLive, requireOriginalAuthority);
        } finally {
            synchronized (this) {
                pending.remove(key);
            }
        }
    }

    private Long reserve(Key key, String digest, int weight, Runnable requireGrantLive,
            Runnable requireOriginalAuthority) {
        String tenant = key.identity().tenant();
        // Each entry costs at least 1 KiB; bound eviction attempts even if other writers
        // continually insert or retire replacement entries while disposal is unlocked.
        int attempts = totalBudget / ENTRY_OVERHEAD_BYTES + 1;
        for (int attempt = 0; attempt < attempts; attempt++) {
            Key victim;
            Entry disposable;
            synchronized (this) {
                if (pending.contains(key)) {
                    return null;
                }
                var current = entries.get(key);
                if (current != null && !expired(current)
                        && Sha256Digests.equalSha256(current.windowSha256, digest)) {
                    // A competing caller may have completed while this one disposed a victim.
                    // Do not rewrite an already eligible identical immutable replica.
                    return null;
                }
                boolean tenantAvailable = tenantWeights.getOrDefault(tenant, 0) <= tenantBudget - weight;
                boolean totalAvailable = used <= totalBudget - weight;
                if (current == null && tenantAvailable && totalAvailable) {
                    long now = ticks.getAsLong();
                    pending.add(key);
                    used += weight;
                    tenantWeights.merge(tenant, weight, Integer::sum);
                    return now;
                }
                if (current != null) {
                    victim = key;
                } else if (!tenantAvailable) {
                    victim = entries.keySet().stream().filter(item -> item.identity().tenant().equals(tenant))
                            .findFirst().orElse(null);
                } else {
                    victim = entries.keySet().stream().findFirst().orElse(null);
                }
                if (victim == null) {
                    // Charged pending, retired or unknown bytes prevent new admission.
                    return null;
                }
                disposable = retire(victim, entries.get(victim));
            }
            if (disposable != null) {
                discard(victim, disposable);
                if (externalBacking) {
                    finishBacking(requireGrantLive, requireOriginalAuthority);
                }
            }
        }
        return null;
    }

    private void finishBacking(Runnable requireGrantLive, Runnable requireOriginalAuthority) {
        requireGrantLive.run();
        if (externalBacking) {
            requireOriginalAuthority.run();
            requireGrantLive.run();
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

    private IOException discard(Key key, Entry entry) {
        try {
            entry.bytes.discard();
        } catch (IOException unavailable) {
            // Unknown physical disposal must not free capacity. A failed reference removal also
            // disables further backing writes. No retired bytes are eligible for a cache hit.
            return unavailable;
        }
        releaseWeight(key, entry.weight);
        return null;
    }

    private synchronized void releaseWeight(Key key, int weight) {
        used -= weight;
        tenantWeights.compute(key.identity().tenant(),
                (tenant, amount) -> amount == weight ? null : amount - weight);
    }
}
