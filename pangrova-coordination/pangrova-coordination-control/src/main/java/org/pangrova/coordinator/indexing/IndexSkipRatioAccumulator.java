package org.pangrova.coordinator.indexing;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Bounded in-process history of the split share index filtering actually skipped, per tenant, table
 * and predicate column. The planner reads it as the historical skip ratio that reduces scan cost.
 */
public final class IndexSkipRatioAccumulator implements IndexSkipRatioRecorder {

    static final int MAX_ENTRIES = 4096;
    static final long MIN_CONSIDERED_SPLITS = 32;

    private final ConcurrentHashMap<Key, Observation> observations = new ConcurrentHashMap<>();
    private final AtomicInteger reserved = new AtomicInteger();
    private final LongAdder droppedObservations = new LongAdder();

    @Override
    public void record(String tenantId, QualifiedTableName table, List<String> columns,
                       long considered, long kept) {
        if (tenantId == null || considered <= 0 || columns.isEmpty()) {
            return;
        }
        long skipped = Math.max(0L, considered - kept);
        for (String column : columns) {
            recordOne(new Key(tenantId, table.catalog(), table.schema(), table.table(), column),
                    considered, skipped);
        }
    }

    private void recordOne(Key key, long considered, long skipped) {
        Observation existing = observations.get(key);
        if (existing != null) {
            existing.add(considered, skipped);
            return;
        }
        if (!reserve()) {
            droppedObservations.increment();
            return;
        }
        Observation fresh = new Observation();
        Observation raced = observations.putIfAbsent(key, fresh);
        if (raced == null) {
            fresh.add(considered, skipped);
            return;
        }
        reserved.decrementAndGet();
        raced.add(considered, skipped);
    }

    private boolean reserve() {
        while (true) {
            int current = reserved.get();
            if (current >= MAX_ENTRIES) {
                return false;
            }
            if (reserved.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    /** Returns the observed skip ratio, or 0.0 until enough splits have been observed. */
    public double skipRatio(String tenantId, QualifiedTableName table, String column) {
        if (tenantId == null) {
            return 0.0;
        }
        Observation observation = observations.get(
                new Key(tenantId, table.catalog(), table.schema(), table.table(), column));
        if (observation == null) {
            return 0.0;
        }
        long considered = observation.considered.sum();
        if (considered < MIN_CONSIDERED_SPLITS) {
            return 0.0;
        }
        return (double) observation.skipped.sum() / considered;
    }

    public long droppedObservations() {
        return droppedObservations.sum();
    }

    private record Key(String tenantId, String catalog, String schema, String table, String column) { }

    private static final class Observation {
        private final LongAdder considered = new LongAdder();
        private final LongAdder skipped = new LongAdder();

        void add(long consideredSplits, long skippedSplits) {
            considered.add(consideredSplits);
            skipped.add(skippedSplits);
        }
    }
}
