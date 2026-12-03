package org.pangrova.common.cdc;

/**
 * The exact observed provider-owned source identity, independent of numeric
 * offsets, stream display name and coordinator ownership revision.
 *
 * <p>This is a bounded observation contract, not an atomic per-record identifier.</p>
 */
public record CdcSourceIncarnation(String provider, String incarnation) {
    public CdcSourceIncarnation {
        if (provider == null || provider.isBlank() || incarnation == null || incarnation.isBlank()) {
            throw new IllegalArgumentException("CDC source requires provider and exact physical incarnation");
        }
    }
}
