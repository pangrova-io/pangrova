package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.coordinator.enums.ScalarSourceObservation;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.connector.IndexSourceSelection;
import org.pangrova.coordinator.indexing.ScalarSelectedSource;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;

import java.util.Optional;

/** Exact selected-source provenance for scalar maintenance, independent of numeric snapshot IDs. */
final class ScalarPublicationSource {

    private ScalarPublicationSource() {}

    /**
     * Authenticates the original physical owner using the exact immutable
     * header, independently of reusable artifact mappings or snapshot expiry.
     * An unknown historical writer never grants rebinding.
     */
    static ScalarSourceObservation observe(IndexDescriptor descriptor, IndexGenerationManifest active,
            ScalarSelectedSource target) {
        if (active == null) {
            return descriptor.lastIndexedSnapshotId() == null ? ScalarSourceObservation.QUALIFIED
                : ScalarSourceObservation.UNAVAILABLE;
        }
        if (!active.indexId().equals(descriptor.indexId()) || active.generation() != descriptor.generation()
                || !active.sourceSnapshot().equals(descriptor.lastIndexedSnapshotId())) {
            return ScalarSourceObservation.UNAVAILABLE;
        }
        if (!active.format().isExactScalar(descriptor.indexType(), active.artifactType())
                || active.scalarSourceAuthority().filter(authority -> authority.verifies(active)).isEmpty()) {
            return ScalarSourceObservation.UNQUALIFIED;
        }
        String snapshot = target.selection().snapshotId().isPresent()
                ? Long.toString(target.selection().snapshotId().orElseThrow()) : "";
        String originalOwner = active.scalarSourceAuthority().orElseThrow().ownerIdentity();
        if (active.sourceSnapshot().equals(snapshot)) {
            return active.sourceId().equals(target.selection().sourceIdentity())
                    && originalOwner.equals(target.physicalOwner().identity())
                    ? ScalarSourceObservation.QUALIFIED : ScalarSourceObservation.UNQUALIFIED;
        }
        return originalOwner.equals(target.physicalOwner().identity())
                ? ScalarSourceObservation.QUALIFIED : ScalarSourceObservation.UNQUALIFIED;
    }

    static ScalarSourceObservation observeCurrent(IndexMetadataStore store, IndexDescriptor descriptor,
            IndexGenerationManifest active, ConnectorAccessorResolver accessors) {
        var selected = current(descriptor, accessors).orElse(null);
        if (selected == null || selected.schemaIdentity().isEmpty()) return ScalarSourceObservation.UNAVAILABLE;
        var observation = IndexSourceSelection.matchesDeclaration(descriptor, selected)
                ? observe(descriptor, active, capture(descriptor, accessors, selected))
                : ScalarSourceObservation.UNQUALIFIED;
        if (!current(descriptor, accessors).filter(value -> IndexSourceSelection.sameSelection(selected, value))
                .isPresent()
                || !store.findActiveIndexGeneration(descriptor.indexId()).equals(Optional.ofNullable(active))
                || !store.findIndex(descriptor.indexId()).filter(descriptor::equals).isPresent()) {
            return ScalarSourceObservation.UNAVAILABLE;
        }
        return observation;
    }

    static ScalarSelectedSource capture(IndexDescriptor descriptor, ConnectorAccessorResolver accessors,
            ConnectorReadSelection selected) {
        String snapshot = selected.snapshotId().isPresent() ? Long.toString(selected.snapshotId().orElseThrow()) : "";
        return ScalarSelectedSource.capture(
                descriptor.withBuildSnapshotId(snapshot, descriptor.updatedAt()), accessors, selected);
    }

    static Optional<ConnectorReadSelection> retained(
            IndexDescriptor descriptor, IndexGenerationManifest active, ConnectorAccessorResolver accessors,
            SnapshotAwareMetadata metadata) {
        if (active.generation() != descriptor.generation() || active.sourceSnapshot().isBlank()
                || !active.format().isExactScalar(descriptor.indexType(), active.artifactType())
                || active.scalarSourceAuthority().filter(authority -> authority.verifies(active)).isEmpty()) {
            return Optional.empty();
        }
        try {
            if (metadata.relation(active.sourceSnapshot(), active.sourceSnapshot()) != SnapshotRelation.SAME) {
                return Optional.empty();
            }
        } catch (SnapshotExpiredException expired) {
            return Optional.empty();
        }
        final ConnectorReadSelection selected;
        try {
            selected = accessors.selectScalarRead(
                    descriptor.withBuildSnapshotId(active.sourceSnapshot(), descriptor.updatedAt()));
        } catch (SnapshotExpiredException expired) {
            return Optional.empty();
        } catch (ConnectorException unavailable) {
            return switch (unavailable.getErrorCode()) {
                case CONNECTOR_SNAPSHOT_NOT_FOUND, CONNECTOR_UNSUPPORTED_OPERATION -> Optional.empty();
                default -> throw unavailable;
            };
        }
        if (!active.sourceId().equals(selected.sourceIdentity())
                || !IndexSourceSelection.matchesDeclaration(descriptor, selected)
                || accessors.validateSelectedSourceOwner(descriptor.catalogName(), selected)
                        .map(PhysicalSourceOwner::identity)
                        .filter(active.scalarSourceAuthority().orElseThrow().ownerIdentity()::equals).isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(selected);
    }

    /** Unknown observations cannot be substituted with an empty source. */
    static Optional<ConnectorReadSelection> current(IndexDescriptor descriptor, ConnectorAccessorResolver accessors) {
        try {
            return accessors.selectCurrentRead(descriptor.catalogName(),
                    new SchemaTableName(descriptor.schemaName(), descriptor.tableName()));
        } catch (ConnectorException unavailable) {
            return switch (unavailable.getErrorCode()) {
                case CONNECTOR_TABLE_NOT_FOUND, CONNECTOR_SNAPSHOT_NOT_FOUND, CONNECTOR_UNSUPPORTED_OPERATION ->
                    Optional.empty();
                default -> throw unavailable;
            };
        }
    }

    /** A blank snapshot string alone is not proof of an empty source or its owner. */
    static boolean exactEmptyBase(IndexDescriptor descriptor, IndexGenerationManifest active) {
        if (active == null || !active.indexId().equals(descriptor.indexId())
                || active.generation() != descriptor.generation()
                || !active.sourceSnapshot().isEmpty()
                || !"".equals(descriptor.lastIndexedSnapshotId())
                || !active.format().isExactScalar(descriptor.indexType(), active.artifactType())
                || active.scalarSourceAuthority().filter(authority -> authority.verifies(active)
                    && active.sourceId().equals(authority.ownerIdentity())).isEmpty()) {
            return false;
        }
        return true;
    }

    static boolean matchesEmptyBase(IndexDescriptor descriptor, IndexGenerationManifest active,
            ConnectorAccessorResolver accessors, ConnectorReadSelection target) {
        if (!exactEmptyBase(descriptor, active)
                || !IndexSourceSelection.matchesDeclaration(descriptor, target)) return false;
        if (target.state() == ReadSnapshotState.EMPTY) {
            return active.sourceId().equals(target.sourceIdentity())
                    && accessors.validateSelectedSourceOwner(descriptor.catalogName(), target)
                            .map(PhysicalSourceOwner::identity).filter(active.sourceId()::equals).isPresent();
        }
        return target.state() == ReadSnapshotState.SNAPSHOT
                && accessors.validateSelectedSourceOwner(descriptor.catalogName(), target)
                        .map(PhysicalSourceOwner::identity).filter(active.sourceId()::equals).isPresent();
    }

    /**
     * Necessary owner and schema equality, not a cross-version value proof.
     * SELECTED_SOURCE evidence still requires the connector's pairwise proof.
     */
    static boolean sameReusableOwner(ConnectorReadSelection prior, ConnectorReadSelection target) {
        return prior.schemaIdentity().isPresent() && prior.schemaIdentity().equals(target.schemaIdentity());
    }
}
