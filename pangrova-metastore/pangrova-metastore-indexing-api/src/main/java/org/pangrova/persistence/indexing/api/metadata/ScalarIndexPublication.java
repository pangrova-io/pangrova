package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/** One active scalar publication from a single authorized read view. Pending files are never visible. */
@Experimental
public record ScalarIndexPublication(IndexDescriptor descriptor, IndexGenerationManifest manifest,
        Map<String, IndexFileMapping> files) {
    public ScalarIndexPublication {
        files = Map.copyOf(files);
        if (descriptor.state() != IndexState.READY || !descriptor.indexId().equals(manifest.indexId())
                || descriptor.generation() != manifest.generation()
                || !manifest.sourceSnapshot().equals(descriptor.lastIndexedSnapshotId())
                || !manifest.format().isExactScalar(descriptor.indexType(), manifest.artifactType())
                || manifest.scalarSourceAuthority().filter(owner -> owner.verifies(manifest)).isEmpty()) {
            throw new IllegalArgumentException("Publication must qualify its exact descriptor and source");
        }
        var transcript = ScalarManifestTranscript.forManifest(manifest);
        var paths = new HashSet<String>();
        for (var entry : new TreeMap<>(files).entrySet()) {
            var row = entry.getValue();
            if (!entry.getKey().equals(row.dataFilePath()) || !row.indexId().equals(descriptor.indexId())
                    || row.generation() != descriptor.generation() || !paths.add(row.indexFilePath())
                    || row.indexSizeBytes() == 0 || !qualifiedLocation(row)) {
                throw new IllegalArgumentException("Invalid scalar publication mapping");
            }
            transcript.append(row);
        }
        if (!transcript.finish().matches(manifest)) {
            throw new IllegalArgumentException("Scalar publication transcript mismatch");
        }
    }

    private static boolean qualifiedLocation(IndexFileMapping row) {
        if (row.originalRevision().isPresent()) {
            return true;
        }
        var path = row.indexFilePath();
        int colon = path.indexOf(':');
        int slash = path.indexOf('/');
        return !path.startsWith("//") && (colon < 0 || slash >= 0 && slash < colon);
    }

    /** Checks the exact builder's immutable result before the authority atomically swaps the active row. */
    public static ScalarIndexPublication prepare(IndexDescriptor staged, IndexPublicationRequest request,
            List<IndexFileMapping> mappings, long epoch) {
        if (staged.state() != IndexState.BUILDING || staged.generation() != request.generation()
                || !staged.indexId().equals(request.indexId())
                || !request.sourceSnapshot().equals(staged.buildSnapshotId())
                || !request.format().isExactScalar(staged.indexType(), request.artifactType())
                || !staged.updatedAt().equals(request.expectedUpdatedAt())
                || request.publishedAt().isBefore(staged.updatedAt())
                || request.expectedObjectCount() != mappings.size()) {
            throw new IllegalArgumentException("Publication no longer matches the staged build");
        }
        var rows = new TreeMap<String, IndexFileMapping>();
        for (var mapping : mappings) {
            if (rows.putIfAbsent(mapping.dataFilePath(), mapping) != null) {
                throw new IllegalArgumentException("Duplicate scalar index input");
            }
        }
        var transcript = ScalarManifestTranscript.forPublication(request);
        rows.values().forEach(transcript::append);
        var summary = transcript.finish();
        var published = new IndexGenerationManifest(request.indexId(), request.sourceId(),
                Optional.of(ScalarSourceAuthority.of(request)), request.generation(), request.sourceSnapshot(),
                request.artifactType(), request.format(), summary.objectCount(), summary.rowCount(), summary.totalBytes(),
                summary.sha256(), epoch, request.publishedAt());
        var ready = new IndexDescriptor(staged.indexId(), staged.indexName(), staged.catalogName(), staged.schemaName(),
                staged.tableName(), staged.columnNames(), staged.indexType(), staged.properties(), IndexState.READY,
                null, staged.generation(), staged.buildSnapshotId(), request.sourceSnapshot(),
                staged.createdAt(), request.publishedAt(), staged.tenantId());
        return new ScalarIndexPublication(ready, published, rows);
    }

    public Optional<IndexFileMapping> select(IndexFileSelection selection, String file) {
        if (!selection.matchesQualifiedPublication(manifest.generation(), manifest.sourceSnapshot(),
                manifest.sourceId(), manifest.artifactType())) return Optional.empty();
        var mapping = files.get(file);
        if (mapping == null || selection.objectScope().isPresent() != mapping.originalRevision().isPresent()) {
            return Optional.empty();
        }
        if (selection.objectScope().isPresent()) {
            var scope = selection.objectScope().orElseThrow();
            if (!scope.tenant().equals(descriptor.tenantId()) || !scope.catalog().equals(descriptor.catalogName())
                    || !scope.schema().equals(descriptor.schemaName())
                    || !scope.incarnation().equals(mapping.catalogIncarnation())
                    || scope.revision() != mapping.catalogRevision()) {
                return Optional.empty();
            }
        }
        return Optional.of(mapping);
    }
}
