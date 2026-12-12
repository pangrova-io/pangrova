package org.pangrova.cache.memory;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import org.pangrova.cache.api.CacheKey;
import org.pangrova.cache.api.CacheLookup;
import org.pangrova.cache.api.CacheStore;

import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;

final class MemoryCacheStore implements CacheStore {
    private record ValueKey(CacheKey key, String groupToken, String entryToken) { }

    private record Entry(String group, String key) { }

    private record Value(String text, long ttlNanos) { }

    // An evicted generation gets a fresh random identity, so an old loader can never win by ABA.
    private final Cache<String, String> groups;
    private final Cache<Entry, String> entries;
    private final Cache<ValueKey, Value> values;
    private final int maxPayloadBytes;
    private static final int GROUP_LOCK_COUNT = 32;
    private final ReentrantLock[] groupLocks = new ReentrantLock[GROUP_LOCK_COUNT];
    private volatile boolean closed;

    MemoryCacheStore(int limit, int maxPayloadBytes) {
        this.maxPayloadBytes = maxPayloadBytes;
        Arrays.setAll(groupLocks, unused -> new ReentrantLock());
        // A minimum weight preserves the entry-count cap even for tiny or empty payloads.
        int minimumWeight = (int) ((maxPayloadBytes + (long) limit - 1) / limit);
        groups = Caffeine.newBuilder().maximumSize(limit).build();
        entries = Caffeine.newBuilder().maximumSize(limit).build();
        var expiry = new Expiry<ValueKey, Value>() {
            public long expireAfterCreate(ValueKey key, Value value, long time) { return value.ttlNanos(); }
            public long expireAfterUpdate(ValueKey key, Value value, long time, long remaining) {
                return value.ttlNanos();
            }
            public long expireAfterRead(ValueKey key, Value value, long time, long remaining) { return remaining; }
        };
        values = Caffeine.newBuilder().maximumWeight(maxPayloadBytes)
                .weigher((ValueKey key, Value value) -> Math.max(minimumWeight, (int) payloadBytes(value.text())))
                .executor(Runnable::run).expireAfter(expiry).build();
    }

    @Override public CacheLookup read(CacheKey key) {
        var lock = lockOpen(key.group());
        try {
            String group = groups.get(key.group(), unused -> UUID.randomUUID().toString());
            String entry = entries.get(new Entry(key.group(), key.entry()), unused -> UUID.randomUUID().toString());
            return new CacheLookup(key, group, entry,
                    Optional.ofNullable(values.getIfPresent(new ValueKey(key, group, entry))).map(Value::text));
        } finally {
            lock.unlock();
        }
    }

    @Override public boolean putIfCurrent(CacheLookup observed, String value, Duration ttl) {
        var lock = lockOpen(observed.key().group());
        try {
            if (ttl.isZero() || ttl.isNegative()) throw new IllegalArgumentException("cache TTL must be positive");
            var key = observed.key();
            if (!observed.groupGeneration().equals(groups.getIfPresent(key.group()))
                    || !observed.entryGeneration().equals(entries.getIfPresent(new Entry(key.group(), key.entry())))) {
                return false;
            }
            Objects.requireNonNull(value);
            long ttlNanos = ttl.toNanos();
            var valueKey = new ValueKey(key, observed.groupGeneration(), observed.entryGeneration());
            // The fence accepted this fill, but expendable oversized values are never retained.
            // Invalidate an existing value in the same generation before accepting the newer fill.
            if (payloadBytes(value) > maxPayloadBytes) {
                values.invalidate(valueKey);
            } else {
                values.put(valueKey, new Value(value, ttlNanos));
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    @Override public void invalidate(String group, String entry) {
        var lock = lockOpen(group);
        try {
            entries.invalidate(new Entry(group, entry));
        } finally {
            lock.unlock();
        }
    }

    @Override public void invalidateGroup(String group) {
        var lock = lockOpen(group);
        try {
            groups.invalidate(group);
        } finally {
            lock.unlock();
        }
    }

    @Override public synchronized void close() {
        closed = true;
        // After closing admission, join the last in-flight operation on each stripe.
        for (var lock : groupLocks) {
            lock.lock();
            lock.unlock();
        }
        values.invalidateAll();
        groups.invalidateAll();
        entries.invalidateAll();
    }

    private static long payloadBytes(String value) {
        // Conservatively charge two bytes per UTF-16 code unit, without allocating encoded bytes.
        return 2L * value.length();
    }

    private ReentrantLock lockOpen(String group) {
        int hash = group.hashCode();
        var lock = groupLocks[(hash ^ (hash >>> 16)) & (groupLocks.length - 1)];
        lock.lock();
        if (closed) {
            lock.unlock();
            throw new IllegalStateException("Memory cache is closed");
        }
        return lock;
    }
}
