package org.pangrova.governance.api.lineage;

import java.util.Objects;

/**
 * Exact source revision a lineage dataset was read from or expired at.
 *
 * <p>The durable lineage payload encodes this record directly, so every component stays a plain
 * JSON value: an absent connector is null rather than an {@code Optional} container.</p>
 *
 * @param connectorId connector that produced the identity, or null when the producing boundary
 *                    does not know it
 * @param identity    connector-scoped revision identity: an Iceberg or Paimon snapshot id, a
 *                    Lance dataset version, or the exact metadata location a system read pinned
 */
public record SourceSnapshot(String connectorId, String identity) {

    public SourceSnapshot {
        Objects.requireNonNull(identity, "identity");
        if (identity.isBlank()) {
            throw new IllegalArgumentException("Source snapshot identity must not be blank");
        }
        if (connectorId != null && connectorId.isBlank()) {
            throw new IllegalArgumentException("Source snapshot connector id must not be blank");
        }
    }
}
