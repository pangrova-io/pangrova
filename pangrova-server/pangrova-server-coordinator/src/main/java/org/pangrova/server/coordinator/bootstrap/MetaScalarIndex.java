package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.IndexBuildClient;
import org.pangrova.metastore.client.IndexPublication;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.persistence.indexing.api.metadata.ScalarIndexPublication;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.build.DataFileInfo;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

/** Submit one complete local scalar transcript and reopen only its exact authoritative generation. */
record MetaScalarIndex(CoordinatorMetaRuntime runtime) {
    ScalarIndexPublication publish(MetaIndexBuildClaims.Selected session, String attempt, IndexBuildClient.Result claim,
            IndexAuthorityClient.Directory directory, IndexPublicationRequest request,
            List<IndexFileMapping> mappings, MetaScalarOriginal source,
            Instant deadline, MetaCallDeadline budget) {
        if (!claim.accepted() || claim.heartbeat().isEmpty() || claim.revision() <= 0) {
            throw new IllegalStateException("Missing original scalar build claim");
        }
        var id = new IndexAuthorityClient.Generation(UUID.fromString(request.indexId()), request.generation());
        var row = row(directory, id);
        if (row.activeRevision().isPresent() || row.generation() != id.generation()) {
            throw new IllegalStateException("Superseded scalar index declaration");
        }
        var descriptor = staged(directory, row, id, row.definition().snapshot().snapshotId(), row.updated());
        source.requireCurrent();
        if (!request.sourceId().equals(source.selection().sourceIdentity())
                || !request.scalarSourceOwnerIdentity().equals(source.selection().physicalOwner().orElseThrow().identity())) {
            throw new IllegalStateException("Publication source differs from the selected physical owner");
        }
        var pending = ScalarIndexPublication.prepare(descriptor, request, mappings, claim.revision());
        requireCoverage(source.files(), pending.files());
        var files =
                new TreeMap<>(pending.files())
                        .values().stream().map(MetaScalarIndex::physical).toList();
        var selected = new IndexPublication.Content(id.index(), id.generation(), request.sourceId(),
                request.scalarSourceOwnerIdentity(), row.definition().snapshot(), row.definition().type(),
                pending.manifest().manifestSha256(), files);
        long revision = session.client().publish(session.enrollment(), attempt, claim.revision(), directory, selected,
                deadline, budget);
        var receipt = readActive(directory.scope(), id, deadline, budget).orElseThrow();
        if (receipt.manifest().publicationEpoch() != revision
                || !receipt.manifest().manifestSha256().equals(selected.manifest())) {
            throw new IllegalStateException("Wrong scalar publication after commit");
        }
        return receipt;
    }

    // Mapping counts alone cannot distinguish a different input roster of the same size.
    static void requireCoverage(List<DataFileInfo> inventory, Map<String, IndexFileMapping> files) {
        if (inventory.size() != files.size()) {
            throw new IllegalArgumentException("Incomplete scalar index inventory");
        }
        var seen = new HashSet<String>();
        for (var input : inventory) {
            var output = files.get(input.filePath());
            if (output == null || !seen.add(input.filePath()) || output.rowCount() != input.rowCount()) {
                throw new IllegalArgumentException("Scalar mapping differs from selected data file");
            }
        }
    }

    private static IndexPublication.Mapping physical(IndexFileMapping value) {
        return new IndexPublication.Mapping(
                value.dataFilePath(),
                value.indexFilePath(),
                value.rowCount(),
                value.indexSizeBytes(),
                value.checksum(),
                value.snapshotToken(),
                value.sequenceNum(),
                value.originalRevision());
    }

    ScalarIndexPublication readActive(IndexAuthorityClient.Directory expected, IndexAuthorityClient.Row expectedRow,
            Instant deadline, MetaCallDeadline budget) {
        var id = new IndexAuthorityClient.Generation(expectedRow.id(), expectedRow.generation());
        var value = runtime.indexAuthority().read(expected.scope(), Optional.of(id), deadline, budget);
        if (!(value instanceof IndexAuthorityClient.Directory directory)
                || !directory.tableUuid().equals(expected.tableUuid()) || !row(directory, id).equals(expectedRow)) {
            throw new IllegalStateException("Index declaration changed during publication read");
        }
        return reopen(directory, id).orElseThrow(() -> new IllegalStateException("Current index publication missing"));
    }

    Optional<ScalarIndexPublication> readActive(IndexAuthorityClient.Scope scope, IndexAuthorityClient.Generation id,
            Instant deadline, MetaCallDeadline budget) {
        var value = runtime.indexAuthority().read(scope, Optional.of(id), deadline, budget);
        if (!(value instanceof IndexAuthorityClient.Directory directory)) {
            throw new IllegalStateException("Index publication read unavailable");
        }
        return reopen(directory, id);
    }

    private static Optional<ScalarIndexPublication> reopen(IndexAuthorityClient.Directory directory,
            IndexAuthorityClient.Generation id) {
        return directory
                .publication()
                .filter(IndexPublication::active)
                .map(
                        p -> {
                            var row = row(directory, id);
                            var content = p.content();
                            long snapshot = content.snapshot().snapshotId();
                            var staged =
                                    staged(
                                            directory,
                                            row,
                                            id,
                                            snapshot,
                                            row.generation() == id.generation()
                                                    ? row.updated()
                                                    : row.created());
                            var mappings =
                                    content.files().stream()
                                            .map(
                                                    f ->
                                                            new IndexFileMapping(
                                                                    staged.indexId(),
                                                                    f.data(),
                                                                    f.artifact(),
                                                                    f.rows(),
                                                                    f.size(),
                                                                    f.checksum(),
                                                                    id.generation(),
                                                                    f.snapshot(),
                                                                    f.sequence(),
                                                                    p.at(),
                                                                    0,
                                                                    f.original(),
                                                                    f.original().isPresent()
                                                                            ? directory
                                                                                    .scope()
                                                                                    .incarnation()
                                                                            : "",
                                                                    f.original().isPresent()
                                                                            ? directory
                                                                                    .scope()
                                                                                    .catalogRevision()
                                                                            : 0))
                                            .toList();
                            var request =
                                    new IndexPublicationRequest(
                                            staged.indexId(),
                                            content.source(),
                                            content.physical(),
                                            id.generation(),
                                            Long.toString(snapshot),
                                            staged.indexType().name(),
                                            IndexGenerationFormat.currentScalar(),
                                            mappings.size(),
                                            staged.updatedAt(),
                                            p.at());
                            var result =
                                    ScalarIndexPublication.prepare(
                                            staged, request, mappings, p.revision());
                            if (!result.manifest().manifestSha256().equals(content.manifest())) {
                                throw new IllegalStateException(
                                        "Invalid scalar publication transcript");
                            }
                            return result;
                        });
    }

    private static IndexAuthorityClient.Row row(IndexAuthorityClient.Directory directory,
            IndexAuthorityClient.Generation id) {
        return directory.rows().stream().filter(r -> r.id().equals(id.index())).findFirst().orElseThrow();
    }

    private static IndexDescriptor staged(IndexAuthorityClient.Directory directory, IndexAuthorityClient.Row row,
            IndexAuthorityClient.Generation id, long snapshot, Instant update) {
        var scope = directory.scope();
        var definition = row.definition();
        return new IndexDescriptor(id.index().toString(), definition.name(), scope.catalog(), scope.schema(),
                scope.table(), definition.columns(), IndexType.fromStableId(definition.type()),
                definition.properties(), IndexState.BUILDING, null, id.generation(), Long.toString(snapshot),
                null, row.created(), update, scope.tenant());
    }
}
