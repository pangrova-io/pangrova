package org.pangrova.protocol.catalog.enums;

import java.util.Optional;

/** Sealed LOOKUP output role derived only from its physical slot kind. */
public enum PaimonLookupOutputRole {
    DATA(PaimonStagedObjectKind.LOOKUP_DATA),
    CHANGELOG(PaimonStagedObjectKind.LOOKUP_CHANGELOG),
    DELETION_VECTOR(PaimonStagedObjectKind.LOOKUP_DELETION_VECTOR);

    private final PaimonStagedObjectKind slot;

    PaimonLookupOutputRole(PaimonStagedObjectKind slot) { this.slot = slot; }

    public PaimonStagedObjectKind slot() { return slot; }

    /** Interpret only LOOKUP slot kinds; older reservation roles remain distinct. */
    public static Optional<PaimonLookupOutputRole> fromSlot(PaimonStagedObjectKind slot) {
        return switch (slot) {
            case LOOKUP_DATA -> Optional.of(DATA);
            case LOOKUP_CHANGELOG -> Optional.of(CHANGELOG);
            case LOOKUP_DELETION_VECTOR -> Optional.of(DELETION_VECTOR);
            case ORDINARY, MOW_DELETION_VECTOR -> Optional.empty();
        };
    }
}
