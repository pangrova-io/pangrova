package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;

/** A replacement proves either the identical selected snapshot or its original physical owner. */
record NativeIndexReplacementSource(Kind kind, NativeSourceIdentity sourceProof) {

    enum Kind { SELECTED_SNAPSHOT, PHYSICAL_OWNER }

    NativeIndexReplacementSource {
        java.util.Objects.requireNonNull(kind, "kind");
        java.util.Objects.requireNonNull(sourceProof, "sourceProof");
    }

    boolean requiresCurrentOwner() {
        return kind == Kind.PHYSICAL_OWNER;
    }
}
