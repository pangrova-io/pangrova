package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.coordinator.indexing.IndexGenerationPublisher;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.NativeIndexCoverageInvalidException;
import org.pangrova.types.value.TypedRow;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Caller-authorized, observation-only view of publication identity and actual mapping coverage. */
final class IndexStatusReader {
    private static final String EMPTY = "EMPTY";

    private final IndexMetadataStore store;
    private final ConnectorAccessorResolver accessors;

    IndexStatusReader(IndexMetadataStore store, ConnectorAccessorResolver accessors) {
        this.store = store;
        this.accessors = accessors;
    }

    /**
     * Bind a single selected physical source for every descriptor; never replace
     * an unavailable selected inventory with a latest/path-only listing.
     */
    List<Status> read(QualifiedTableName table, List<IndexDescriptor> descriptors) {
        if (descriptors.isEmpty()) return List.of();
        var selected = selectCurrent(table);
        var current = new SourceObservation(selected, currentPaths(table, selected));
        var statuses = descriptors.stream().map(descriptor -> readOne(descriptor, current)).toList();
        if (!sameSelection(selected, selectCurrent(table))) {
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

    private Optional<Set<String>> currentPaths(QualifiedTableName table, Optional<ConnectorReadSelection> selected) {
        if (selected.isEmpty() || selected.orElseThrow().schemaIdentity().isEmpty()) return Optional.empty();
        try {
            return accessors.findSelectedScalarFiles(table.catalog(), selected.orElseThrow())
                    .map(files -> files.stream().map(DataFileInfo::filePath).collect(Collectors.toUnmodifiableSet()));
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
                && left.schemaIdentity().equals(right.schemaIdentity());
    }

    private Status readOne(IndexDescriptor descriptor, SourceObservation source) {
        var active = store.findActiveIndexGeneration(descriptor.indexId());
        var status = active.map(manifest -> assess(descriptor, source, manifest))
                .orElseGet(() -> Status.observed(source, null, Freshness.NO_PUBLICATION, null));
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
            return Status.observed(source, manifest, Freshness.UNQUALIFIED, null);
        }
        var published = publishedPaths(descriptor, manifest);
        Long publishedCount = published.map(paths -> (long) paths.size()).orElse(null);
        var freshness = freshness(descriptor, source, manifest);
        var status = Status.observed(source, manifest, freshness, publishedCount);
        if (freshness != Freshness.CURRENT_SOURCE || published.isEmpty() || source.paths().isEmpty()) {
            return status;
        }
        return status.withCoverage(manifest, published.orElseThrow(), source.paths().orElseThrow());
    }

    private Optional<Set<String>> publishedPaths(IndexDescriptor descriptor, IndexGenerationManifest manifest) {
        if (!descriptor.indexType().requiresNativeArtifact()) {
            return Optional.of(Set.copyOf(store.getIndexedDataFilePaths(descriptor.indexId(), manifest.generation())));
        }
        String artifactType = descriptor.indexType() == IndexType.VECTOR
                ? "VECTOR_INDEX" : "TEXT_INDEX";
        if (!artifactType.equals(manifest.artifactType()) || manifest.sourceSnapshot().isBlank()) {
            return Optional.empty();
        }
        try {
            // Reuse the existing durable Native job/page/output coverage proof;
            // this is not evidence of current table incarnation or ANN recall.
            return Optional.of(Set.copyOf(store.getNativeIndexSourcePaths(descriptor, manifest)));
        } catch (NativeIndexCoverageInvalidException | UnsupportedOperationException unqualified) {
            return Optional.empty();
        }
    }

    private static Freshness freshness(IndexDescriptor descriptor, SourceObservation source,
            IndexGenerationManifest manifest) {
        if (descriptor.state() != IndexState.READY) return Freshness.NOT_READY;
        if (!manifest.sourceSnapshot().equals(descriptor.lastIndexedSnapshotId())) {
            return Freshness.UNQUALIFIED;
        }
        if (source.selected().isEmpty()) return Freshness.UNKNOWN;
        String publishedSnapshot = publicationSnapshot(manifest);
        if (publishedSnapshot == null) return Freshness.UNQUALIFIED;
        if (!source.snapshotDisplay().equals(publishedSnapshot)) return Freshness.SOURCE_CHANGED;
        // Native source_id retains the existing FQN contract, not the
        // connector-selected incarnation identity. Comparing paths/numbers alone
        // cannot qualify current coverage.
        if (!IndexGenerationPublisher.hasExactFormat(descriptor, manifest)) {
            return Freshness.UNQUALIFIED;
        }
        var selected = source.selected().orElseThrow();
        if (!manifest.sourceId().equals(selected.sourceIdentity())) return Freshness.SOURCE_CHANGED;
        return matchesSchema(descriptor, selected) ? Freshness.CURRENT_SOURCE : Freshness.UNQUALIFIED;
    }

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

    private static String publicationSnapshot(IndexGenerationManifest manifest) {
        if (SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(manifest.sourceSnapshot())
                || (manifest.sourceSnapshot().isBlank()
                    && IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER.equals(
                            manifest.format().writerBuildId()))) {
            return EMPTY;
        }
        return manifest.sourceSnapshot().isBlank() ? null : manifest.sourceSnapshot();
    }

    private record SourceObservation(Optional<ConnectorReadSelection> selected, Optional<Set<String>> paths) {
        String snapshotDisplay() {
            return selected.map(source -> source.state() == ReadSnapshotState.EMPTY ? EMPTY
                    : Long.toString(source.snapshotId().orElseThrow())).orElse(null);
        }

        Long currentCount() { return paths.map(files -> (long) files.size()).orElse(null); }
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

        private static Status observed(SourceObservation source, IndexGenerationManifest manifest,
                Freshness freshness, Long publishedCount) {
            return new Status(source.snapshotDisplay(), manifest == null ? null : manifest.generation(),
                    manifest == null ? null : IndexStatusReader.publicationSnapshot(manifest),
                    manifest == null ? null : manifest.publishedAt().toString(),
                    freshness, Coverage.UNKNOWN, publishedCount, source.currentCount(), null, null);
        }

        private Status withCoverage(IndexGenerationManifest manifest, Set<String> published, Set<String> current) {
            long covered = current.stream().filter(published::contains).count();
            boolean inconsistent = manifest.objectCount() != published.size() || !current.containsAll(published)
                    || (EMPTY.equals(publicationSnapshot) && (manifest.rowCount() != 0 || manifest.totalBytes() != 0));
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
