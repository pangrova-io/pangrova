package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.coordinator.enums.NativeIndexReplacementKind;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;

/** A replacement proves either the identical selected snapshot or its original physical owner. */
record NativeIndexReplacementSource(NativeIndexReplacementKind kind, NativeSourceIdentity sourceProof) {


    NativeIndexReplacementSource {
        java.util.Objects.requireNonNull(kind, "kind");
        java.util.Objects.requireNonNull(sourceProof, "sourceProof");
    }

    boolean requiresCurrentOwner() {
        return kind == NativeIndexReplacementKind.PHYSICAL_OWNER;
    }
}
