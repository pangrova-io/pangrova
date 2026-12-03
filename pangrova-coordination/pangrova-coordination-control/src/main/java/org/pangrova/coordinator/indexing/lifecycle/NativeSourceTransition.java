package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.coordinator.enums.NativeSourceObservation;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.connector.IndexSourceSelection;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;

import java.util.Optional;

/** Exact current/original published owner admission; never a lineage or mapping-reuse proof. */
final class NativeSourceTransition {

    private NativeSourceTransition() {}

    static boolean isEmptyBase(IndexDescriptor descriptor, IndexGenerationManifest active) {
        return descriptor.indexType().requiresNativeArtifact() && active != null
                && SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(active.sourceSnapshot());
    }

    static NativeSourceObservation observe(IndexMetadataStore indexes, IndexBuildServices builds,
            IndexDescriptor descriptor, IndexGenerationManifest active,
            ConnectorAccessorResolver accessors, String targetSnapshot) {
        if (!descriptor.indexType().requiresNativeArtifact()
                || (active != null && active.generation() != descriptor.generation())
                || descriptor.lastIndexedSnapshotId() == null) {
            return NativeSourceObservation.UNAVAILABLE;
        }
        var selected = currentSelection(descriptor, accessors, targetSnapshot).orElse(null);
        if (selected == null) return NativeSourceObservation.UNAVAILABLE;
        var result = qualify(descriptor, builds, active, accessors, selected,
                descriptor.lastIndexedSnapshotId().equals(targetSnapshot));
        if (result == NativeSourceObservation.UNAVAILABLE) return result;
        // Only the same current source and immutable active descriptor may
        // yield a definitive decision; the reservation CAS is still required.
        return observationCurrent(indexes, descriptor, active, accessors, targetSnapshot, selected)
                ? result : NativeSourceObservation.UNAVAILABLE;
    }

    private static NativeSourceObservation qualify(IndexDescriptor descriptor, IndexBuildServices builds,
            IndexGenerationManifest active, ConnectorAccessorResolver accessors,
            ConnectorReadSelection selected, boolean sameSnapshot) {
        var expected = builds.aiNative().publishedSourceProof(descriptor, active).orElse(null);
        if (expected == null) {
            return active != null && sameSnapshot ? NativeSourceObservation.UNQUALIFIED
                : NativeSourceObservation.UNAVAILABLE;
        }
        if (!IndexSourceSelection.matchesDeclaration(descriptor, selected)
                || (sameSnapshot && !expected.selectedIdentity().equals(selected.sourceIdentity()))) {
            return NativeSourceObservation.UNQUALIFIED;
        }
        var owner = accessors.validateSelectedSourceOwner(descriptor.catalogName(), selected);
        if (owner.isEmpty()) return NativeSourceObservation.UNAVAILABLE;
        return expected.ownerIdentity().equals(owner.orElseThrow().identity())
                ? NativeSourceObservation.QUALIFIED : NativeSourceObservation.UNQUALIFIED;
    }

    /** Current source selected with the exact requested snapshot, independently of publication admission. */
    static Optional<ConnectorReadSelection> currentSelection(IndexDescriptor descriptor,
            ConnectorAccessorResolver accessors, String targetSnapshot) {
        return accessors.selectCurrentRead(descriptor.catalogName(),
                        new SchemaTableName(descriptor.schemaName(), descriptor.tableName()))
                .filter(selected -> selected.schemaIdentity().isPresent())
                .filter(selected -> SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(targetSnapshot)
                        ? selected.state() == ReadSnapshotState.EMPTY
                        : selected.state() == ReadSnapshotState.SNAPSHOT
                            && Long.toString(selected.snapshotId().orElseThrow()).equals(targetSnapshot));
    }

    /** Observe again before returning a decision; callers still own their individual mutation/refresh fences. */
    static boolean observationCurrent(IndexMetadataStore indexes, IndexDescriptor descriptor,
            IndexGenerationManifest active, ConnectorAccessorResolver accessors, String targetSnapshot,
            ConnectorReadSelection selected) {
        return currentSelection(descriptor, accessors, targetSnapshot)
                .filter(current -> IndexSourceSelection.sameSelection(selected, current)).isPresent()
                && indexes.findActiveIndexGeneration(descriptor.indexId()).equals(Optional.ofNullable(active))
                && indexes.findIndex(descriptor.indexId()).filter(descriptor::equals).isPresent();
    }
}
