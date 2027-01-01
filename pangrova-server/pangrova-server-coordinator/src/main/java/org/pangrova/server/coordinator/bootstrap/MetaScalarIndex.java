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

/** Submit one complete scalar transcript and reopen only its exact authoritative generation. */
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
        if (revision <= claim.revision()) {
            throw new IllegalStateException("Scalar publication did not advance its original claim");
        }
        var published = new IndexAuthorityClient.Row(row.id(), row.generation(), row.definition(),
                row.created(), row.updated(), Optional.of(revision));
        var proof = readPublication(directory, published, deadline, budget);
        requireReceipt(selected, revision, proof);
        return reopen(directory, published, proof);
    }

    // The file transcript covers path, length and checksum, but not the provider's object version.
    static void requireReceipt(IndexPublication.Content selected, long revision, IndexPublication proof) {
        if (!proof.active() || proof.revision() != revision || !proof.content().equals(selected)) {
            throw new IllegalStateException("Wrong scalar publication after commit");
        }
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
        return reopen(expected, expectedRow, readPublication(expected, expectedRow, deadline, budget));
    }

    private IndexPublication readPublication(IndexAuthorityClient.Directory expected,
            IndexAuthorityClient.Row expectedRow, Instant deadline, MetaCallDeadline budget) {
        var id = new IndexAuthorityClient.Generation(expectedRow.id(), expectedRow.generation());
        var value = runtime.indexAuthority().read(expected.scope(), Optional.of(id), deadline, budget);
        if (!(value instanceof IndexAuthorityClient.Directory directory)
                || !directory.tableUuid().equals(expected.tableUuid()) || !row(directory, id).equals(expectedRow)) {
            throw new IllegalStateException("Index declaration changed during publication read");
        }
        return directory.publication().filter(IndexPublication::active)
                .filter(p -> expectedRow.activeRevision().filter(rev -> rev == p.revision()).isPresent())
                .orElseThrow(() -> new IllegalStateException("Current index publication missing"));
    }

    private static ScalarIndexPublication reopen(IndexAuthorityClient.Directory directory,
            IndexAuthorityClient.Row row, IndexPublication proof) {
        var content = proof.content();
        var id = new IndexAuthorityClient.Generation(row.id(), row.generation());
        long snapshot = content.snapshot().snapshotId();
        var staged = staged(directory, row, id, snapshot, row.updated());
        var scope = directory.scope();
        var mappings = content.files().stream().map(f -> new IndexFileMapping(
                staged.indexId(), f.data(), f.artifact(), f.rows(), f.size(), f.checksum(),
                id.generation(), f.snapshot(), f.sequence(), proof.at(), 0, f.original(),
                f.original().isPresent() ? scope.incarnation() : "",
                f.original().isPresent() ? scope.catalogRevision() : 0)).toList();
        var request = new IndexPublicationRequest(staged.indexId(), content.source(), content.physical(),
                id.generation(), Long.toString(snapshot), staged.indexType().name(),
                IndexGenerationFormat.currentScalar(), mappings.size(), staged.updatedAt(), proof.at());
        var result = ScalarIndexPublication.prepare(staged, request, mappings, proof.revision());
        if (!result.manifest().manifestSha256().equals(content.manifest())) {
            throw new IllegalStateException("Invalid scalar publication transcript");
        }
        return result;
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
