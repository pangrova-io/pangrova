package org.pangrova.indexing.storage;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.indexing.api.data.IndexData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * High-concurrency cache for loaded index data, keyed by index, data file, generation and exact artifact URI.
 *
 * <p>Backed by Caffeine with {@code maximumWeight} + {@code weigher} for byte-based
 * eviction (W-TinyLFU policy). Replaces the previous hand-written LRU implementation
 * that used {@code ConcurrentLinkedDeque} with manual compaction.</p>
 *
 * <p>Membership changes update both reverse lookups under the primary key's atomic Caffeine
 * computation. Automatic evictions use the synchronous eviction listener. Empty buckets are
 * removed in the same per-scope map operation that removes the last key. Hits are lock-free;
 * an invalidation enumerates only the affected resident keys.</p>
 */
@ThreadSafe
public final class IndexCache {

    private static final Logger LOG = LoggerFactory.getLogger(IndexCache.class);

    // Charge retained identifiers and a minimum metadata allowance even for empty index data.
    private static final int ENTRY_ALLOWANCE = 96;

    private final Cache<CacheKey, IndexData> cache;
    private final ConcurrentHashMap<String, Set<CacheKey>> indexIdIndex;
    private final ConcurrentHashMap<String, Set<CacheKey>> dataFileIndex;
    private final long maxSizeBytes;

    /** Creates a cache bounded by the given maximum size in bytes. */
    public IndexCache(long maxSizeBytes) {
        if (maxSizeBytes <= 0) {
            throw new IllegalArgumentException("maxSizeBytes must be positive");
        }
        this.maxSizeBytes = maxSizeBytes;
        this.indexIdIndex = new ConcurrentHashMap<>();
        this.dataFileIndex = new ConcurrentHashMap<>();
        this.cache = Caffeine.newBuilder()
                .maximumWeight(maxSizeBytes)
                .weigher((CacheKey key, IndexData data) -> (int) weight(key, data))
                .evictionListener((CacheKey key, IndexData value, RemovalCause cause) -> {
                    if (key != null) {
                        unlink(key);
                        LOG.debug("event=index_cache_eviction indexId={} dataFilePath={} "
                                        + "generation={} cause={} sizeBytes={}",
                                key.indexId(), key.dataFilePath(), key.generation(),
                                cause, value != null ? value.estimatedSizeInBytes() : 0);
                    }
                })
                .recordStats()
                .build();
    }

    /**
     * Retrieves cached index data, or null if not present.
     *
     * <p>On cache miss, invalidates any older-generation entries for the same
     * indexId+dataFilePath to prevent stale data from persisting.</p>
     */
    public IndexData get(String indexId, String dataFilePath, int generation) {
        return get(new CacheKey(indexId, dataFilePath, generation, ""));
    }

    /** Resolves an exact immutable artifact; a hit for a different URI is not a hit for this key. */
    public IndexData get(CacheKey key) {
        IndexData result = cache.getIfPresent(key);
        if (result == null) {
            invalidateOlderGenerations(key.indexId(), key.dataFilePath(), key.generation());
        }
        return result;
    }

    /**
     * Inserts or updates index data in the cache.
     *
     * <p>The caller supplies provider-prepared data and transfers read-only
     * retention to the cache. Weight includes its additional retained buffers.</p>
     *
     * <p>Caffeine handles eviction automatically via maximumWeight policy.</p>
     */
    public void put(String indexId, String dataFilePath, int generation, IndexData data) {
        put(new CacheKey(indexId, dataFilePath, generation, ""), data);
    }

    /** Admits one provider-prepared immutable artifact under its exact identity. */
    public void put(CacheKey key, IndexData data) {
        long retained = weight(key, data);
        if (retained > maxSizeBytes || retained > Integer.MAX_VALUE) {
            remove(key);
            return;
        }
        cache.asMap().compute(key, (resident, previous) -> {
            if (previous == null) {
                addMember(indexIdIndex, resident.indexId(), resident);
                addMember(dataFileIndex, resident.dataFilePath(), resident);
            }
            return data;
        });
    }

    private static long weight(CacheKey key, IndexData data) {
        long value = data.estimatedSizeInBytes();
        if (value < 0) throw new IllegalArgumentException("Negative index cache entry size");
        long chars = (long) key.indexId().length() + key.dataFilePath().length() + key.artifactPath().length();
        long overhead = ENTRY_ALLOWANCE + 2L * chars;
        return value > Long.MAX_VALUE - overhead ? Long.MAX_VALUE : value + overhead;
    }

    private static void addMember(ConcurrentHashMap<String, Set<CacheKey>> index, String scope, CacheKey key) {
        index.compute(scope, (ignored, current) -> {
            var members = current == null ? ConcurrentHashMap.<CacheKey>newKeySet() : current;
            members.add(key);
            return members;
        });
    }

    private static void removeMember(ConcurrentHashMap<String, Set<CacheKey>> index, String scope, CacheKey key) {
        index.computeIfPresent(scope, (ignored, members) -> {
            members.remove(key);
            return members.isEmpty() ? null : members;
        });
    }

    private void unlink(CacheKey key) {
        removeMember(indexIdIndex, key.indexId(), key);
        removeMember(dataFileIndex, key.dataFilePath(), key);
    }

    private void remove(CacheKey key) {
        cache.asMap().computeIfPresent(key, (resident, value) -> {
            unlink(resident);
            return null;
        });
    }

    // Exposes only the count for invariant tests; it is not a live reference to either index.
    int retainedScopes() { return indexIdIndex.size() + dataFileIndex.size(); }

    /**
     * Removes all cached entries for the given index.
     * O(k) where k = entries for this indexId, via secondary index lookup.
     * Also cleans up {@code dataFileIndex} references for removed keys.
     */
    public void invalidateIndex(String indexId) {
        var members = indexIdIndex.get(indexId);
        if (members != null) Set.copyOf(members).forEach(this::remove);
    }

    /**
     * Removes all cached entries for the given data file path.
     * O(k) where k = entries for this dataFilePath, via secondary index lookup.
     * Also cleans up {@code indexIdIndex} references for removed keys.
     */
    public void invalidateDataFile(String dataFilePath) {
        var members = dataFileIndex.get(dataFilePath);
        if (members != null) Set.copyOf(members).forEach(this::remove);
    }

    /** Returns the current number of cached entries. */
    public int size() {
        cache.cleanUp();
        return (int) cache.estimatedSize();
    }

    /**
     * Returns the current total estimated weight in bytes.
     * Note: Caffeine eviction is asynchronous, so this is an approximation.
     */
    public long currentSizeBytes() {
        cache.cleanUp();
        return cache.policy().eviction()
                .map(eviction -> eviction.weightedSize().orElse(0L))
                .orElse(0L);
    }

    /**
     * Returns the access-order deque size. With Caffeine, this is equivalent
     * to the estimated entry count (kept for API compatibility with existing
     * property tests).
     */
    public int accessOrderSize() {
        cache.cleanUp();
        return (int) cache.estimatedSize();
    }

    /** Returns the current cache hit rate (0.0–1.0). */
    public double hitRate() {
        return cache.stats().hitRate();
    }

    /** Returns the total number of cache hits. */
    public long hitCount() {
        return cache.stats().hitCount();
    }

    /** Returns the total number of cache misses. */
    public long missCount() {
        return cache.stats().missCount();
    }

    /** Returns the total number of evictions. */
    public long evictionCount() {
        return cache.stats().evictionCount();
    }

    /**
     * Returns the Caffeine CacheStats snapshot for observability integration.
     */
    public CacheStats stats() {
        return cache.stats();
    }

    /**
     * Removes entries for the same indexId+dataFilePath with generation older
     * than currentGeneration. Called on cache miss to clean up stale entries.
     */
    private void invalidateOlderGenerations(String indexId, String dataFilePath, int currentGeneration) {
        Set<CacheKey> fileKeys = dataFileIndex.get(dataFilePath);
        Set<CacheKey> indexKeys = indexIdIndex.get(indexId);
        if (fileKeys == null || indexKeys == null) {
            return;
        }
        Set<CacheKey> candidates = fileKeys.size() <= indexKeys.size() ? fileKeys : indexKeys;
        for (CacheKey key : candidates) {
            if (key.generation() < currentGeneration
                    && key.indexId().equals(indexId)
                    && key.dataFilePath().equals(dataFilePath)) {
                remove(key);
            }
        }
    }

    /** Path is part of the identity: a retried or republished writer must never alias another artifact. */
    public record CacheKey(String indexId, String dataFilePath, int generation, String artifactPath) {
        public CacheKey {
            java.util.Objects.requireNonNull(indexId, "indexId");
            java.util.Objects.requireNonNull(dataFilePath, "dataFilePath");
            java.util.Objects.requireNonNull(artifactPath, "artifactPath");
            if (generation < 0) throw new IllegalArgumentException("Negative index generation");
        }
    }
}
