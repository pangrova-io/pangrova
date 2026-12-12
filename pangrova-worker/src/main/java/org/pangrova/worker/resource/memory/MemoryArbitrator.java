package org.pangrova.worker.resource.memory;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.worker.resource.tenant.TenantResourceTracker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Single source of truth for all memory accounting in the resource SPI layer.
 *
 * <p>All memory pools created via {@link #subPool(String, MemoryPool)} delegate their
 * reserve/release operations through this arbitrator. This eliminates dual-ledger inconsistency by
 * ensuring exactly one authoritative counter for global memory usage.</p>
 *
 * <p>The owner ledger and global usage change together under this object's monitor. Shrink
 * callbacks execute outside the monitor and may return reservations concurrently.</p>
 */
@ThreadSafe
public class MemoryArbitrator {

    private static final Logger LOG = LoggerFactory.getLogger(MemoryArbitrator.class);

    private final Budget budget;
    private final long allocatableBudget;
    private volatile long usedMemory;
    private long unkeyedReservations;
    private final Map<String, QueryAllocation> queryAllocations = new HashMap<>();
    private final Map<MemoryPool, Long> poolAllocations = new HashMap<>();
    private final TenantResourceTracker tenantTracker;

    private record Budget(long total, long systemReserved) {
        Budget {
            if (systemReserved < 0 || total < systemReserved) {
                throw new IllegalArgumentException("Reserved system memory must fit the total budget");
            }
        }
    }

    private record QueryAllocation(String tenantId, long bytes) {}

    /** Registered shrinkable consumers that can release memory on demand. */
    private final ConcurrentHashMap<String, ShrinkableMemoryConsumer> consumers =
            new ConcurrentHashMap<>();

    public MemoryArbitrator(long totalBudget, long systemPoolReserved) {
        this(totalBudget, systemPoolReserved, null);
    }

    /**
     * Creates a memory arbitrator with optional tenant quota enforcement.
     *
     * @param totalBudget total memory budget in bytes
     * @param systemPoolReserved bytes reserved for system pool
     * @param tenantTracker per-tenant resource tracker (null disables tenant enforcement)
     */
    public MemoryArbitrator(
            long totalBudget, long systemPoolReserved, TenantResourceTracker tenantTracker) {
        this(new Budget(totalBudget, systemPoolReserved), tenantTracker);
    }

    private MemoryArbitrator(Budget budget, TenantResourceTracker tenantTracker) {
        this.budget = budget;
        this.allocatableBudget = budget.total() - budget.systemReserved();
        this.tenantTracker = tenantTracker;
        LOG.info(
                "MemoryArbitrator initialized: totalBudget={}, reserved={}, allocatable={},"
                    + " tenantAware={}",
                budget.total(),
                budget.systemReserved(),
                allocatableBudget,
                tenantTracker != null);
    }

    // --- Sub-pool management (single source of truth API) ---

    /**
     * Creates a sub-pool backed by this arbitrator. The returned pool delegates all reserve/release
     * operations through this arbitrator, ensuring a single authoritative ledger.
     *
     * @param name human-readable pool name
     * @param parent parent pool (used for hierarchy tracking; may be null for root-level)
     * @return a new ArbitratedMemoryPool that delegates to this arbitrator
     */
    public synchronized ArbitratedMemoryPool subPool(String name, MemoryPool parent) {
        long parentMax = parent != null ? parent.getMaxBytes() : allocatableBudget;
        ArbitratedMemoryPool pool = new ArbitratedMemoryPool(name, parentMax, this);
        poolAllocations.put(pool, 0L);
        LOG.info("event=sub_pool_created name={} maxBytes={}", name, parentMax);
        return pool;
    }

    /**
     * Reserves bytes for a specific pool, enforcing both the pool's local cap and the global
     * budget. This is the unified entry point for pool-based memory accounting.
     *
     * @param pool the pool requesting memory
     * @param bytes requested byte count (positive)
     * @return actual bytes reserved (0 if denied)
     */
    public synchronized long reserve(MemoryPool pool, long bytes) {
        if (bytes <= 0 || pool == null) {
            return 0;
        }
        long owned = poolAllocations.getOrDefault(pool, 0L);
        long allocated = tryAllocate(Math.min(bytes, pool.getMaxBytes() - owned));
        if (allocated > 0) {
            poolAllocations.merge(pool, allocated, Long::sum);
        }
        return allocated;
    }

    /**
     * Releases bytes from a specific pool back to the global budget.
     *
     * @param pool the pool releasing memory
     * @param bytes byte count to release (positive)
     */
    public synchronized void release(MemoryPool pool, long bytes) {
        if (bytes <= 0 || pool == null) {
            return;
        }
        long owned = poolAllocations.getOrDefault(pool, 0L);
        long released = Math.min(bytes, owned);
        if (released > 0) {
            if (released == owned) {
                poolAllocations.remove(pool);
            } else {
                poolAllocations.put(pool, owned - released);
            }
            usedMemory -= released;
        }
    }

    /**
     * Returns a snapshot of per-pool memory usage. Keys are pool names, values are currently
     * allocated bytes.
     *
     * @return unmodifiable map of pool name to allocated bytes
     */
    public synchronized Map<String, Long> snapshot() {
        return poolAllocations.entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(e -> e.getKey().getName(), Map.Entry::getValue, Long::sum));
    }

    /**
     * Returns an immutable snapshot of actual query-key allocations, including serialized buffers.
     */
    public synchronized Map<String, Long> queryAllocationsSnapshot() {
        return queryAllocations.entrySet().stream()
                .collect(
                        Collectors.toUnmodifiableMap(
                                Map.Entry::getKey, entry -> entry.getValue().bytes()));
    }

    // --- Query-based allocation API (existing) ---

    public MemoryPressure getPressure() {
        if (allocatableBudget == 0) return MemoryPressure.CRITICAL;
        double ratio = (double) usedMemory / allocatableBudget;
        return MemoryPressure.fromRatio(ratio);
    }

    /** Requests memory for a query against the global allocatable budget. */
    public long requestMemory(String queryId, long bytes) {
        return requestMemory(queryId, null, bytes);
    }

    /** Charges the original tenant and the global budget for the lifetime of this query allocation. */
    public synchronized long requestMemory(String queryId, String tenantId, long bytes) {
        if (bytes <= 0) return 0;
        Objects.requireNonNull(queryId, "queryId");
        var current = queryAllocations.get(queryId);
        if (current != null && !Objects.equals(current.tenantId(), tenantId)) {
            throw new IllegalArgumentException("Query allocation tenant differs from its current owner");
        }
        boolean tracked = tenantTracker != null && tenantId != null;
        if (tracked && !tenantTracker.tryAllocateMemory(tenantId, bytes)) return 0;
        long allocated = tryAllocate(bytes);
        if (tracked && allocated < bytes) tenantTracker.releaseMemory(tenantId, bytes - allocated);
        if (allocated > 0) {
            long owned = current == null ? 0 : current.bytes();
            queryAllocations.put(queryId, new QueryAllocation(tenantId, owned + allocated));
        }
        return allocated;
    }

    /** Releases up to the outstanding bytes charged to this query and its original tenant. */
    public synchronized void release(String queryId, long bytes) {
        var current = queryAllocations.get(queryId);
        if (bytes <= 0 || current == null) return;
        long released = Math.min(bytes, current.bytes());
        if (tenantTracker != null && current.tenantId() != null) {
            tenantTracker.releaseMemory(current.tenantId(), released);
        }
        if (released == current.bytes()) {
            queryAllocations.remove(queryId);
        } else {
            queryAllocations.put(queryId, new QueryAllocation(current.tenantId(), current.bytes() - released));
        }
        usedMemory -= released;
    }

    public long getUsedMemory() {
        return usedMemory;
    }

    public long getAvailableMemory() {
        return allocatableBudget - usedMemory;
    }

    public long getTotalBudget() {
        return budget.total();
    }

    public long getSystemReserved() {
        return budget.systemReserved();
    }

    /**
     * Clears all query and pool allocations and resets used memory to zero. Called during shutdown
     * to release all tracked resources.
     */
    public synchronized void clearAllocations() {
        int cleared = queryAllocations.size() + poolAllocations.size();
        if (tenantTracker != null) {
            for (var owner : queryAllocations.values()) {
                if (owner.tenantId() != null) tenantTracker.releaseMemory(owner.tenantId(), owner.bytes());
            }
        }
        queryAllocations.clear();
        poolAllocations.clear();
        unkeyedReservations = 0;
        usedMemory = 0;
        LOG.info("Cleared {} allocations during shutdown", cleared);
    }

    // --- Shrinkable consumer registration and global reserve API ---

    /**
     * Registers a shrinkable memory consumer. When memory pressure is high and a new reservation
     * cannot be satisfied, the arbitrator will invoke {@link ShrinkableMemoryConsumer#shrink(long)}
     * on registered consumers.
     */
    public void registerConsumer(ShrinkableMemoryConsumer consumer) {
        if (consumer == null) {
            return;
        }
        consumers.put(consumer.consumerId(), consumer);
        LOG.info("event=consumer_registered consumerId={}", consumer.consumerId());
    }

    /** Unregisters a previously registered consumer. */
    public void unregisterConsumer(String consumerId) {
        if (consumerId == null) {
            return;
        }
        consumers.remove(consumerId);
        LOG.info("event=consumer_unregistered consumerId={}", consumerId);
    }

    /**
     * Reserves memory from the global budget. If insufficient space is available, triggers shrink
     * callbacks on registered consumers to reclaim memory.
     *
     * <p>This method is the unified entry point for all memory consumers (native off-heap, Java
     * heap buffers) to participate in a single global memory cap, preventing OS-level OOM.</p>
     *
     * @param bytes requested byte count (positive)
     * @return actual bytes reserved (0 if denied even after shrink attempts)
     */
    public long reserve(long bytes) {
        if (bytes <= 0) {
            return 0;
        }
        long available;
        synchronized (this) {
            available = getAvailableMemory();
            if (bytes <= available) return reserveUnkeyed(bytes);
        }
        triggerShrink(bytes - available);
        synchronized (this) {
            return reserveUnkeyed(bytes);
        }
    }

    /**
     * Releases a previously reserved amount back to the global budget. Used by non-query consumers
     * (e.g., native memory coordinator).
     *
     * @param bytes byte count to release (positive)
     */
    public synchronized void releaseReservation(long bytes) {
        if (bytes <= 0) {
            return;
        }
        long released = Math.min(bytes, unkeyedReservations);
        unkeyedReservations -= released;
        usedMemory -= released;
    }

    /**
     * Triggers shrink callbacks on all registered consumers to reclaim at least {@code
     * targetBytes}. Consumers are invoked in order of descending current usage (largest consumer
     * first).
     *
     * @param targetBytes desired bytes to reclaim
     * @return total bytes actually reclaimed across all consumers
     */
    long triggerShrink(long targetBytes) {
        List<ShrinkableMemoryConsumer> sorted = new ArrayList<>(consumers.values());
        sorted.sort((a, b) -> Long.compare(b.currentUsageBytes(), a.currentUsageBytes()));

        long totalReclaimed = 0;
        for (ShrinkableMemoryConsumer consumer : sorted) {
            long remaining = targetBytes - totalReclaimed;
            if (remaining <= 0) {
                break;
            }
            long reclaimed = consumer.shrink(remaining);
            if (reclaimed > 0) {
                totalReclaimed += reclaimed;
                LOG.info(
                        "event=consumer_shrink consumerId={} reclaimed={} target={}",
                        consumer.consumerId(),
                        reclaimed,
                        remaining);
            }
        }
        return totalReclaimed;
    }

    // --- Internal helpers ---

    private long tryAllocate(long requested) {
        long allocated = Math.min(requested, getAvailableMemory());
        usedMemory += allocated;
        return allocated;
    }

    private long reserveUnkeyed(long requested) {
        long allocated = tryAllocate(requested);
        unkeyedReservations += allocated;
        return allocated;
    }
}
