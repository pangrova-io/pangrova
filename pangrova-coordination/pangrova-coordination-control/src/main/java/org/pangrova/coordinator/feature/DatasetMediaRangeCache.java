package org.pangrova.coordinator.feature;

import org.pangrova.file.access.FileSpaceAccessService.StageHeadScope;
import org.pangrova.file.api.access.StageObjectRetention.Challenge;
import org.pangrova.file.api.access.StageObjectRetention.JoinedWindow;
import org.pangrova.file.api.access.StageObjectRetention.Window;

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

    private record Entry(JoinedWindow bytes, int weight, long insertedAt) {}

    private final LongSupplier ticks;
    private final int totalBudget;
    private final int tenantBudget;
    private final LinkedHashMap<Key, Entry> entries = new LinkedHashMap<>(16, LRU_LOAD_FACTOR, true);
    private final HashMap<String, Integer> tenantWeights = new HashMap<>();
    private int used;

    DatasetMediaRangeCache() {
        this(System::nanoTime, TOTAL_BYTES, TENANT_BYTES);
    }

    DatasetMediaRangeCache(LongSupplier ticks, int totalBudget, int tenantBudget) {
        if (tenantBudget <= 0 || totalBudget < tenantBudget) {
            throw new IllegalArgumentException("Invalid retained Dataset media cache budgets");
        }
        this.ticks = ticks;
        this.totalBudget = totalBudget;
        this.tenantBudget = tenantBudget;
    }

    synchronized JoinedWindow get(Key key) {
        var entry = entries.get(key);
        if (entry == null) {
            return null;
        }
        if (ticks.getAsLong() - entry.insertedAt() >= TTL_NANOS) {
            remove(key);
            return null;
        }
        return entry.bytes();
    }

    synchronized void put(Key key, JoinedWindow transfer) {
        var exact = transfer.require(key.object(), key.interval());
        int weight = key.interval().length() + ENTRY_OVERHEAD_BYTES;
        if (weight > tenantBudget) {
            return;
        }
        String tenant = key.identity().tenant();
        remove(key);
        // Select victims before updating counters; the budget is exact under the short lock.
        while (tenantWeights.getOrDefault(tenant, 0) > tenantBudget - weight) {
            var victim = entries.keySet().stream().filter(item -> item.identity().tenant().equals(tenant))
                    .findFirst().orElseThrow();
            remove(victim);
        }
        while (used > totalBudget - weight) {
            remove(entries.keySet().iterator().next());
        }
        entries.put(key, new Entry(exact, weight, ticks.getAsLong()));
        used += weight;
        tenantWeights.merge(tenant, weight, Integer::sum);
    }

    private void remove(Key key) {
        var entry = entries.remove(key);
        if (entry != null) {
            used -= entry.weight();
            tenantWeights.compute(key.identity().tenant(),
                    (tenant, amount) -> amount == entry.weight() ? null : amount - entry.weight());
        }
    }
}
