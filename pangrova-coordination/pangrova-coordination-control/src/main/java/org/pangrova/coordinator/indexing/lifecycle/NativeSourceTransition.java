package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.NativeSourceOwnerObservation;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;

import java.util.Optional;

/** Exact current/retained owner admission; never a lineage or mapping-reuse proof. */
final class NativeSourceTransition {
    enum Observation { QUALIFIED, UNQUALIFIED, UNAVAILABLE }

    private NativeSourceTransition() {}

    static boolean isEmptyBase(IndexDescriptor descriptor, IndexGenerationManifest active) {
        return descriptor.indexType().requiresNativeArtifact() && active != null
                && SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(active.sourceSnapshot());
    }

    static Observation observe(IndexMetadataStore indexes, IndexBuildServices builds,
            IndexDescriptor descriptor, IndexGenerationManifest active,
            ConnectorAccessorResolver accessors, String targetSnapshot) {
        if (!descriptor.indexType().requiresNativeArtifact()
                || (active != null && active.generation() != descriptor.generation())
                || descriptor.lastIndexedSnapshotId() == null) {
            return Observation.UNAVAILABLE;
        }
        var selected = selectedCurrent(descriptor, accessors, targetSnapshot).orElse(null);
        if (selected == null) return Observation.UNAVAILABLE;
        var result = active != null && active.sourceSnapshot().equals(targetSnapshot)
                ? qualifySameSnapshot(descriptor, builds, active, selected)
                : qualifyTransition(descriptor, builds, active, accessors, selected);
        if (result == Observation.UNAVAILABLE) return result;
        // Only the same current source and immutable active descriptor may
        // yield a definitive decision; the reservation CAS is still required.
        return selectedCurrent(descriptor, accessors, targetSnapshot)
                .filter(current -> IndexSourceSelection.sameSelection(selected, current)).isPresent()
                && indexes.findActiveIndexGeneration(descriptor.indexId()).equals(Optional.ofNullable(active))
                && indexes.findIndex(descriptor.indexId()).filter(descriptor::equals).isPresent()
                ? result : Observation.UNAVAILABLE;
    }

    private static Observation qualifySameSnapshot(IndexDescriptor descriptor, IndexBuildServices builds,
            IndexGenerationManifest active, ConnectorReadSelection selected) {
        var expected = builds.aiNative().publishedSourceIdentity(descriptor, active);
        return expected.filter(selected.sourceIdentity()::equals).isPresent()
                && IndexSourceSelection.matchesDeclaration(descriptor, selected)
                ? Observation.QUALIFIED : Observation.UNQUALIFIED;
    }

    private static Observation qualifyTransition(IndexDescriptor descriptor, IndexBuildServices builds,
            IndexGenerationManifest active, ConnectorAccessorResolver accessors, ConnectorReadSelection selected) {
        var expected = builds.aiNative().publishedSourceOwner(descriptor, active);
        if (expected.state() == NativeSourceOwnerObservation.State.UNAVAILABLE) {
            return Observation.UNAVAILABLE;
        }
        if (expected.state() == NativeSourceOwnerObservation.State.CHANGED
                || !IndexSourceSelection.matchesDeclaration(descriptor, selected)
                || (active == null && isIndexedSnapshot(descriptor, selected)
                    && expected.selectedIdentity().filter(selected.sourceIdentity()::equals).isEmpty())) {
            return Observation.UNQUALIFIED;
        }
        var owner = selected.state() == ReadSnapshotState.EMPTY ? Optional.of(selected.sourceIdentity())
                : accessors.emptySelectedSourceIdentity(descriptor.catalogName(), selected);
        if (owner.isEmpty()) return Observation.UNAVAILABLE;
        return owner.equals(expected.identity()) ? Observation.QUALIFIED : Observation.UNQUALIFIED;
    }

    private static boolean isIndexedSnapshot(IndexDescriptor descriptor, ConnectorReadSelection selected) {
        return selected.state() == ReadSnapshotState.SNAPSHOT
                && Long.toString(selected.snapshotId().orElseThrow()).equals(descriptor.lastIndexedSnapshotId());
    }

    private static Optional<ConnectorReadSelection> selectedCurrent(IndexDescriptor descriptor,
            ConnectorAccessorResolver accessors, String targetSnapshot) {
        return accessors.selectCurrentRead(descriptor.catalogName(),
                        new SchemaTableName(descriptor.schemaName(), descriptor.tableName()))
                .filter(selected -> selected.schemaIdentity().isPresent())
                .filter(selected -> SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(targetSnapshot)
                        ? selected.state() == ReadSnapshotState.EMPTY
                        : selected.state() == ReadSnapshotState.SNAPSHOT
                            && Long.toString(selected.snapshotId().orElseThrow()).equals(targetSnapshot));
    }
}
