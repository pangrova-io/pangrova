package org.pangrova.worker.cache;

import static org.pangrova.common.validation.Preconditions.checkArgument;
import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Java-side configuration for the native async data cache and SSD cache.
 * Passed across the JNI boundary during native engine initialization.
 *
 * @param enabled                whether native caching is active
 * @param memoryCacheBytes       RAM budget for the in-memory data cache (e.g. 8 GB)
 * @param ssdCachePath           local path for SSD-backed cache (e.g. /mnt/nvme0/native-cache)
 * @param ssdCacheBytes          SSD cache capacity in bytes (e.g. 100 GB)
 * @param ssdShards              number of SSD cache shards for parallel I/O (e.g. 8)
 * @param checkpointIntervalBytes SSD checkpoint interval in bytes; 0 disables checkpointing
 *                                (native SsdCache won't persist its index, so restarts lose
 *                                the warm cache). Set to e.g. 1 GB for warm restart.
 * @param artifactCachePath       quota-isolated content-addressed artifact cache path
 * @param artifactCacheBytes      artifact cache capacity, independent of data-page SSD cache
 * @param artifactTenantBytes     per-tenant artifact disk ceiling, zero uses the Worker capacity
 * @param artifactIndexMemoryBytes hard RAM quota for parsed artifact indexes
 */
public record NativeCacheConfig(
        boolean enabled,
        long memoryCacheBytes,
        String ssdCachePath,
        long ssdCacheBytes,
        int ssdShards,
        long checkpointIntervalBytes,
        String artifactCachePath,
        long artifactCacheBytes,
        long artifactTenantBytes,
        long artifactIndexMemoryBytes
) {

    private static final long SSD_REGION_BYTES = 64L << 20;

    public NativeCacheConfig {
        checkNotNull(ssdCachePath, "ssdCachePath must not be null");
        checkNotNull(artifactCachePath, "artifactCachePath must not be null");
        checkArgument(artifactTenantBytes >= 0 && artifactTenantBytes <= artifactCacheBytes,
                "artifactTenantBytes must be between zero and artifactCacheBytes");
        if (enabled) {
            checkArgument(memoryCacheBytes > 0, "memoryCacheBytes must be positive when enabled");
            validateSsd(ssdCachePath, ssdCacheBytes, ssdShards, checkpointIntervalBytes);
            checkArgument(!artifactCachePath.isBlank(),
                    "artifactCachePath must not be blank when enabled");
            checkArgument(artifactCacheBytes > 0,
                    "artifactCacheBytes must be positive when enabled");
            checkArgument(artifactIndexMemoryBytes > 0,
                    "artifactIndexMemoryBytes must be positive when enabled");
        }
    }

    /** Validate before starting the Worker. Velox rounds capacity up to a region per shard. */
    public static void validateSsd(String directory, long bytes, int shards, long checkpoint) {
        checkArgument(bytes >= 0, "ssdCacheBytes must be non-negative");
        checkArgument(shards > 0, "ssdShards must be positive when enabled");
        checkArgument(checkpoint >= 0, "checkpointIntervalBytes must be non-negative");
        if (bytes == 0) {
            return;
        }
        java.nio.file.Path root = java.nio.file.Path.of(directory).normalize();
        checkArgument(root.isAbsolute() && root.getParent() != null && !root.toString().equals("/dev/null"),
                "SSD cache requires an absolute, dedicated local directory");
        long quantum = SSD_REGION_BYTES * shards;
        checkArgument(bytes % quantum == 0 && bytes / quantum <= Integer.MAX_VALUE,
                "SSD capacity must grant whole 64 MiB regions per shard");
        checkArgument(checkpoint == 0 || checkpoint >= shards,
                "SSD checkpoint interval must allow at least one byte per shard");
    }

    /** Disabled sentinel — no native caching. */
    public static final NativeCacheConfig DISABLED =
            new NativeCacheConfig(false, 0, "/dev/null", 0, 1, 0,
                    "/dev/null", 0, 0, 0);

    /** Default checkpoint interval: 1 GB — enables SSD warm restart. */
    public static final long DEFAULT_CHECKPOINT_INTERVAL_BYTES = 1L * 1024 * 1024 * 1024;

    /** Default config: 8 GB memory cache, 100 GB SSD cache with 8 shards, 1 GB checkpoint. */
    public static final NativeCacheConfig DEFAULT = new NativeCacheConfig(
            true,
            8L * 1024 * 1024 * 1024,
            "/mnt/nvme0/native-cache",
            100L * 1024 * 1024 * 1024,
            8,
            DEFAULT_CHECKPOINT_INTERVAL_BYTES,
            "/mnt/nvme0/pangrova-artifacts",
            100L * 1024 * 1024 * 1024,
            0,
            2L * 1024 * 1024 * 1024);
}
