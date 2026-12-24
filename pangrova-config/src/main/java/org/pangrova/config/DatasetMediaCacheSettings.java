package org.pangrova.config;

import org.pangrova.config.enums.DatasetMediaCacheMode;

import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;

/** Deployment-owned byte replica settings; no source credentials or authorization. */
public record DatasetMediaCacheSettings(DatasetMediaCacheMode mode, Optional<Path> privateRoot) {
    public DatasetMediaCacheSettings {
        Objects.requireNonNull(mode, "Dataset media cache mode");
        Objects.requireNonNull(privateRoot, "Dataset media cache root");
        if (mode == DatasetMediaCacheMode.MEMORY) {
            if (privateRoot.isPresent()) {
                throw new IllegalArgumentException("MEMORY Dataset media cache does not accept a replica root");
            }
        } else {
            var root = privateRoot.orElseThrow(() ->
                    new IllegalArgumentException("External Dataset media cache requires a private replica root"));
            if (!root.isAbsolute() || !root.equals(root.normalize()) || root.getParent() == null) {
                throw new IllegalArgumentException("Dataset media cache replica root must be absolute and normalized");
            }
        }
    }

    public static DatasetMediaCacheSettings defaults() {
        return new DatasetMediaCacheSettings(DatasetMediaCacheMode.MEMORY, Optional.empty());
    }

    public boolean externalReplica() {
        return mode != DatasetMediaCacheMode.MEMORY;
    }
}
