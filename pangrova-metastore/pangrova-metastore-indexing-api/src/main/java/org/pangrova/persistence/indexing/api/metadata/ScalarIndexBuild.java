package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Conditional scalar build against one selected declaration and its original builder. */
@Experimental
public record ScalarIndexBuild(IndexDescriptor definition, String principal, long revision) {
    public ScalarIndexBuild {
        if (definition.state() != IndexState.BUILDING || definition.indexType().requiresNativeArtifact()
                || definition.buildSnapshotId() == null || definition.buildSnapshotId().isBlank()
                || principal == null || principal.isBlank() || revision < 1) {
            throw new IllegalArgumentException("Invalid scalar build declaration");
        }
    }

    public boolean matches(String builder, String index, int generation, long expectedRevision) {
        return principal.equals(builder) && definition.indexId().equals(index)
                && definition.generation() == generation && revision == expectedRevision;
    }

    public ScalarIndexPublication prepare(String builder, long expectedRevision, IndexPublicationRequest request,
            List<IndexFileMapping> outputs, long epoch) {
        if (!matches(builder, request.indexId(), request.generation(), expectedRevision)) {
            throw new IllegalStateException("Stale or foreign scalar build");
        }
        return ScalarIndexPublication.prepare(definition, request, outputs, epoch);
    }

    public static Optional<ScalarIndexBuild> rebuild(ScalarIndexPublication current, String builder,
            long expectedEpoch, int generation, String snapshot, Instant at, long revision) {
        var ready = current.descriptor();
        if (current.manifest().publicationEpoch() != expectedEpoch || ready.generation() == Integer.MAX_VALUE
                || generation != ready.generation() + 1 || at.isBefore(ready.updatedAt())) {
            return Optional.empty();
        }
        return Optional.of(new ScalarIndexBuild(new IndexDescriptor(ready.indexId(), ready.indexName(),
                ready.catalogName(), ready.schemaName(), ready.tableName(), ready.columnNames(), ready.indexType(),
                ready.properties(), IndexState.BUILDING, null, generation, snapshot, ready.lastIndexedSnapshotId(),
                ready.createdAt(), at, ready.tenantId()), builder, revision));
    }
}
