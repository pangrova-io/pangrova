package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.NativeIndexCoverageInvalidException;
import org.pangrova.persistence.indexing.api.metadata.ScalarGenerationCoverage;
import org.pangrova.types.value.TypedRow;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Caller-authorized, observation-only view of publication identity and actual mapping coverage. */
final class IndexStatusReader {
    private static final String EMPTY = "EMPTY";

    private final IndexMetadataStore store;
    private final ConnectorAccessorResolver accessors;
    private final Optional<NativeIndexPublicationSource> nativeSource;

    IndexStatusReader(IndexMetadataStore store, ConnectorAccessorResolver accessors,
            Optional<NativeIndexPublicationSource> nativeSource) {
        this.store = store;
        this.accessors = accessors;
        this.nativeSource = nativeSource;
    }

    /**
     * Bind a single selected physical source for every descriptor; never replace
     * an unavailable selected inventory with a latest/path-only listing.
     */
    List<Status> read(QualifiedTableName table, List<IndexDescriptor> descriptors) {
        if (descriptors.isEmpty()) return List.of();
        var selected = selectCurrent(table);
        var owner = physicalOwner(table, selected);
        var current = new SourceObservation(selected, currentRows(table, selected), owner);
        var statuses = descriptors.stream().map(descriptor -> readOne(descriptor, current)).toList();
        var reselected = selectCurrent(table);
        if (!sameSelection(selected, reselected)
                || !owner.equals(physicalOwner(table, reselected))) {
            // Neither file counts nor freshness from the first observation may
            // masquerade as the source that changed while the command ran.
            return Collections.nCopies(descriptors.size(), Status.changed());
        }
        return statuses;
    }

    private Optional<ConnectorReadSelection> selectCurrent(QualifiedTableName table) {
        try {
            return accessors.selectCurrentRead(table.catalog(), new SchemaTableName(table.schema(), table.table()));
        } catch (ConnectorException unavailable) {
            return switch (unavailable.getErrorCode()) {
                case CONNECTOR_TABLE_NOT_FOUND, CONNECTOR_SNAPSHOT_NOT_FOUND, CONNECTOR_UNSUPPORTED_OPERATION ->
                    Optional.empty();
                default -> throw unavailable;
            };
        }
    }

    private Optional<String> physicalOwner(QualifiedTableName table, Optional<ConnectorReadSelection> selected) {
        if (selected.isEmpty() || selected.orElseThrow().schemaIdentity().isEmpty()) return Optional.empty();
        try {
            return accessors.validateSelectedSourceOwner(table.catalog(), selected.orElseThrow())
                    .map(PhysicalSourceOwner::identity);
        } catch (ConnectorException unavailable) {
            return switch (unavailable.getErrorCode()) {
                case CONNECTOR_TABLE_NOT_FOUND, CONNECTOR_SNAPSHOT_NOT_FOUND, CONNECTOR_UNSUPPORTED_OPERATION ->
                    Optional.empty();
                default -> throw unavailable;
            };
        } catch (SnapshotExpiredException expired) {
            return Optional.empty();
        }
    }

    private Optional<Map<String, Long>> currentRows(QualifiedTableName table,
            Optional<ConnectorReadSelection> selected) {
        if (selected.isEmpty() || selected.orElseThrow().schemaIdentity().isEmpty()) return Optional.empty();
        try {
            return accessors.findSelectedScalarFiles(table.catalog(), selected.orElseThrow())
                    .map(files -> files.stream().collect(Collectors.toUnmodifiableMap(
                            DataFileInfo::filePath, DataFileInfo::rowCount)));
        } catch (SnapshotExpiredException expired) {
            return Optional.empty();
        }
    }

    private static boolean sameSelection(Optional<ConnectorReadSelection> first,
            Optional<ConnectorReadSelection> second) {
        if (first.isEmpty() || second.isEmpty()) return first.isEmpty() && second.isEmpty();
        var left = first.orElseThrow();
        var right = second.orElseThrow();
        return left.state() == right.state()
                && left.snapshotId().equals(right.snapshotId())
                && left.sourceIdentity().equals(right.sourceIdentity())
                && left.schemaIdentity().equals(right.schemaIdentity())
                && left.physicalOwner().equals(right.physicalOwner());
    }

    private Status readOne(IndexDescriptor descriptor, SourceObservation source) {
        var active = store.findActiveIndexGeneration(descriptor.indexId());
        var status = active.map(manifest -> assess(descriptor, source, manifest))
                .orElseGet(() -> Status.observed(descriptor, source, null, Freshness.NO_PUBLICATION, null));
        // The immutable generation and descriptor must still be the exact
        // observations used to read coverage. A publication must not combine
        // old and new generations, even when data paths overlap.
        if (store.findIndex(descriptor.indexId()).filter(descriptor::equals).isEmpty()
                || !store.findActiveIndexGeneration(descriptor.indexId()).equals(active)) {
            return Status.changed();
        }
        return status;
    }

    private Status assess(IndexDescriptor descriptor, SourceObservation source, IndexGenerationManifest manifest) {
        if (!descriptor.indexId().equals(manifest.indexId()) || descriptor.generation() != manifest.generation()) {
            return Status.observed(descriptor, source, manifest, Freshness.UNQUALIFIED, null);
        }
        var freshness = freshness(descriptor, source, manifest);
        if (!descriptor.indexType().requiresNativeArtifact()) {
            return assessScalar(descriptor, source, manifest, freshness);
        }
        var published = nativePublishedPaths(descriptor, manifest);
        var status = Status.observed(descriptor, source, manifest, freshness,
                published.map(paths -> (long) paths.size()).orElse(null));
        if (freshness != Freshness.CURRENT_SOURCE || published.isEmpty() || source.rows().isEmpty()) {
            return status;
        }
        return status.withNativeCoverage(published.orElseThrow(), source.rows().orElseThrow().keySet());
    }

    private Status assessScalar(IndexDescriptor descriptor, SourceObservation source,
            IndexGenerationManifest manifest, Freshness freshness) {
        final ScalarGenerationCoverage proof;
        try {
            proof = store.inspectScalarGeneration(manifest);
        } catch (UnsupportedOperationException unavailable) {
            return Status.observed(descriptor, source, manifest, freshness, null);
        }
        if (proof.state() == ScalarGenerationCoverage.State.OBSERVATION_CHANGED) return Status.changed();
        var status = Status.observed(descriptor, source, manifest, freshness,
                proof.indexedRows().map(rows -> (long) rows.size()).orElse(null));
        if (freshness != Freshness.CURRENT_SOURCE || source.rows().isEmpty()) return status;
        return status.withScalarCoverage(proof, source.rows().orElseThrow());
    }

    private Optional<Set<String>> nativePublishedPaths(IndexDescriptor descriptor, IndexGenerationManifest manifest) {
        String artifactType = descriptor.indexType() == IndexType.VECTOR
                ? "VECTOR_INDEX" : "TEXT_INDEX";
        if (!artifactType.equals(manifest.artifactType()) || manifest.sourceSnapshot().isBlank()) {
            return Optional.empty();
        }
        try {
            // Validate actual source allocations and the complete Native
            // publication aggregate independently from selected identity or recall.
            return Optional.of(Set.copyOf(store.getNativeIndexSourcePaths(descriptor, manifest)));
        } catch (NativeIndexCoverageInvalidException | UnsupportedOperationException unqualified) {
            return Optional.empty();
        }
    }

    private Freshness freshness(IndexDescriptor descriptor, SourceObservation source,
            IndexGenerationManifest manifest) {
        if (descriptor.state() != IndexState.READY) return Freshness.NOT_READY;
        if (!manifest.sourceSnapshot().equals(descriptor.lastIndexedSnapshotId())) {
            return Freshness.UNQUALIFIED;
        }
        if (source.selected().isEmpty()) return Freshness.UNKNOWN;
        String publishedSnapshot = publicationSnapshot(descriptor, manifest);
        if (publishedSnapshot == null) return Freshness.UNQUALIFIED;
        if (!source.snapshotDisplay().equals(publishedSnapshot)) return Freshness.SOURCE_CHANGED;
        var selected = source.selected().orElseThrow();
        var publishedSource = publicationSource(descriptor, manifest);
        if (publishedSource.isEmpty()) return Freshness.UNQUALIFIED;
        if (source.physicalOwner().isEmpty()) return Freshness.UNKNOWN;
        var proof = publishedSource.orElseThrow();
        if (!source.physicalOwner().orElseThrow().equals(proof.owner())
                || !proof.selection().equals(selected.sourceIdentity())) {
            return Freshness.SOURCE_CHANGED;
        }
        return matchesSchema(descriptor, selected) ? Freshness.CURRENT_SOURCE : Freshness.UNQUALIFIED;
    }

    private Optional<PublicationSource> publicationSource(IndexDescriptor descriptor,
            IndexGenerationManifest manifest) {
        if (descriptor.indexType().requiresNativeArtifact()) {
            // Native source_id remains the FQN. The canonical dependency captures both identities.
            return nativeSource.flatMap(sourceReader -> sourceReader.sourceProof(descriptor, manifest))
                    .map(proof -> new PublicationSource(proof.selectedIdentity(), proof.ownerIdentity()));
        }
        if (!manifest.format().isExactScalar(descriptor.indexType(), manifest.artifactType())) {
            return Optional.empty();
        }
        return manifest.scalarSourceAuthority().filter(proof -> proof.verifies(manifest))
                .map(proof -> new PublicationSource(manifest.sourceId(), proof.ownerIdentity()));
    }

    private record PublicationSource(String selection, String owner) {}

    private static boolean matchesSchema(IndexDescriptor descriptor, ConnectorReadSelection selected) {
        return selected.schemaIdentity().map(schema -> {
            try {
                return IndexSchemaFingerprint.of(descriptor.columnNames(), schema.fields())
                        .equals(descriptor.sourceSchemaFingerprint());
            } catch (IllegalArgumentException missingColumn) {
                return false;
            }
        }).orElse(false);
    }

    private static String publicationSnapshot(IndexDescriptor descriptor, IndexGenerationManifest manifest) {
        if (SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(manifest.sourceSnapshot())
                || (manifest.sourceSnapshot().isEmpty()
                    && manifest.format().isExactScalar(descriptor.indexType(), manifest.artifactType()))) {
            return EMPTY;
        }
        return manifest.sourceSnapshot().isBlank() ? null : manifest.sourceSnapshot();
    }

    private record SourceObservation(Optional<ConnectorReadSelection> selected, Optional<Map<String, Long>> rows,
            Optional<String> physicalOwner) {
        String snapshotDisplay() {
            return selected.map(source -> source.state() == ReadSnapshotState.EMPTY ? EMPTY
                    : Long.toString(source.snapshotId().orElseThrow())).orElse(null);
        }

        Long currentCount() { return rows.map(files -> (long) files.size()).orElse(null); }
    }

    private enum Freshness {
        CURRENT_SOURCE, SOURCE_CHANGED, NO_PUBLICATION, NOT_READY, UNQUALIFIED, UNKNOWN, RESTRICTED,
        OBSERVATION_CHANGED
    }

    private enum Coverage { COMPLETE, PARTIAL, INCONSISTENT, UNKNOWN }

    record Status(String currentSnapshot, Integer publicationGeneration, String publicationSnapshot,
            String publishedAt, Freshness freshness, Coverage coverage, Long publishedSourceObjects,
            Long currentFiles, Long coveredFiles, Double coverageRatio) {
        static Status restricted() {
            return new Status(null, null, null, null, Freshness.RESTRICTED, Coverage.UNKNOWN,
                    null, null, null, null);
        }

        static Status changed() {
            return new Status(null, null, null, null, Freshness.OBSERVATION_CHANGED, Coverage.UNKNOWN,
                    null, null, null, null);
        }

        private static Status observed(IndexDescriptor descriptor, SourceObservation source,
                IndexGenerationManifest manifest, Freshness freshness, Long publishedCount) {
            return new Status(source.snapshotDisplay(), manifest == null ? null : manifest.generation(),
                    manifest == null ? null : IndexStatusReader.publicationSnapshot(descriptor, manifest),
                    manifest == null ? null : manifest.publishedAt().toString(),
                    freshness, Coverage.UNKNOWN, publishedCount, source.currentCount(), null, null);
        }

        private Status withScalarCoverage(ScalarGenerationCoverage proof, Map<String, Long> current) {
            if (proof.indexedRows().isEmpty()) {
                return new Status(currentSnapshot, publicationGeneration, publicationSnapshot, publishedAt,
                        freshness, Coverage.INCONSISTENT, null, currentFiles, null, null);
            }
            var published = proof.indexedRows().orElseThrow();
            long covered = current.keySet().stream().filter(published::containsKey).count();
            boolean inconsistent = !proof.verifiesSelectedMembers(current);
            Coverage status = inconsistent ? Coverage.INCONSISTENT
                    : covered == current.size() ? Coverage.COMPLETE : Coverage.PARTIAL;
            Double ratio = inconsistent ? null : current.isEmpty() ? 1.0 : (double) covered / current.size();
            return new Status(currentSnapshot, publicationGeneration, publicationSnapshot, publishedAt,
                    freshness, status, publishedSourceObjects, currentFiles, covered, ratio);
        }

        private Status withNativeCoverage(Set<String> published, Set<String> current) {
            // Native allocation proof has already validated every output role
            // and aggregate. Its artifact count is not the count of source files.
            long covered = current.stream().filter(published::contains).count();
            boolean inconsistent = !current.containsAll(published);
            Coverage status = inconsistent ? Coverage.INCONSISTENT
                    : covered == current.size() ? Coverage.COMPLETE : Coverage.PARTIAL;
            Double ratio = inconsistent ? null : current.isEmpty() ? 1.0 : (double) covered / current.size();
            return new Status(currentSnapshot, publicationGeneration, publicationSnapshot, publishedAt,
                    freshness, status, publishedSourceObjects, currentFiles, covered, ratio);
        }

        TypedRow appendTo(TypedRow.Builder row) {
            return row.putString("current_snapshot_id", currentSnapshot)
                    .putRaw("publication_generation", publicationGeneration)
                    .putString("publication_snapshot_id", publicationSnapshot)
                    .putString("published_at", publishedAt)
                    .putString("freshness_status", freshness.name())
                    .putString("coverage_status", coverage.name())
                    .putRaw("published_source_objects", publishedSourceObjects)
                    .putRaw("current_files", currentFiles)
                    .putRaw("covered_files", coveredFiles)
                    .putRaw("coverage_ratio", coverageRatio)
                    .build();
        }
    }
}
