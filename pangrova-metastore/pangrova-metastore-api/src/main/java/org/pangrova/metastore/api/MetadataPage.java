package org.pangrova.metastore.api;

import org.pangrova.common.api.annotation.Internal;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** One actual bounded metadata page, with its original continuation and observation expiry. */
@Internal
public record MetadataPage<R, C>(List<R> rows, Optional<C> next, Instant expiresAt) {
    public MetadataPage {
        rows = List.copyOf(rows);
        Objects.requireNonNull(next, "next");
        Objects.requireNonNull(expiresAt, "expiresAt");
    }
}
