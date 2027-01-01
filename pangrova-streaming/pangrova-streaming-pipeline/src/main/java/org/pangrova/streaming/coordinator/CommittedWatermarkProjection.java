package org.pangrova.streaming.coordinator;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.streaming.api.watermark.WatermarkStore;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Process-local monotonic projection of committed Meta CDC frontiers.
 * MetaServer remains the sole authority; a restarted maintenance owner rebuilds
 * this projection from the exact committed snapshot and never advances a source on its own.
 */
@ThreadSafe
public final class CommittedWatermarkProjection implements WatermarkStore {
    private final ConcurrentHashMap<String, Instant> positions = new ConcurrentHashMap<>();

    /** Drop all local observations at the boundary between elected maintenance terms. */
    public void reset() {
        positions.clear();
    }

    @Override
    public Instant advance(String tableName, Instant watermark) {
        Objects.requireNonNull(tableName, "tableName");
        Objects.requireNonNull(watermark, "watermark");
        if (tableName.isBlank()) throw new IllegalArgumentException("Watermark table name must not be blank");
        return positions.merge(tableName, watermark, (previous, proposed) ->
                previous.isAfter(proposed) ? previous : proposed);
    }

    @Override
    public Optional<Instant> load(String tableName) {
        Objects.requireNonNull(tableName, "tableName");
        return Optional.ofNullable(positions.get(tableName));
    }
}
