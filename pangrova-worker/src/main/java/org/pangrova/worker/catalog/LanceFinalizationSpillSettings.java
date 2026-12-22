package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;

import java.nio.file.Path;
import java.util.Objects;

/** Dedicated Worker-local capacity, independent of the per-task grant and remote Shuffle. */
@Internal
public record LanceFinalizationSpillSettings(Path directory, long capacityBytes) {
    public LanceFinalizationSpillSettings {
        Objects.requireNonNull(directory);
        if (!directory.isAbsolute() || capacityBytes <= 0 || capacityBytes == Long.MAX_VALUE) {
            throw new IllegalArgumentException("Indexed Lance producer requires an explicit bounded spill volume");
        }
    }
}
