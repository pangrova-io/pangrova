package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.common.validation.Preconditions;

/** A replacement proves either the identical selected snapshot or its retained physical owner. */
record NativeIndexReplacementSource(Kind kind, String identity) {

    enum Kind { SELECTED_SNAPSHOT, PHYSICAL_OWNER }

    NativeIndexReplacementSource {
        java.util.Objects.requireNonNull(kind, "kind");
        Preconditions.requireText(identity, "identity");
    }

    boolean requiresCurrentOwner() {
        return kind == Kind.PHYSICAL_OWNER;
    }
}
