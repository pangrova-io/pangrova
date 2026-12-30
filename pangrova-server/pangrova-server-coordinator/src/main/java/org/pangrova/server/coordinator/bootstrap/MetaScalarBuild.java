package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.indexing.ScalarSelectedSource;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.build.BuildFileMapping;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.build.ScalarBuildPublication;
import org.pangrova.metastore.client.IndexAuthorityClient;
import org.pangrova.metastore.client.IndexBuildClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Build against the statement's exact input and publish before releasing the same physical writer's claim. */
record MetaScalarBuild(CoordinatorMetaRuntime runtime, IndexBuildCoordinator builder, String outputRoot) {
    private static final Logger LOG = LoggerFactory.getLogger(MetaScalarBuild.class);
    private static final Duration CLEANUP_BUDGET = Duration.ofSeconds(5);

    void submit(IndexDescriptor index, IndexAuthorityClient.Directory directory, ConnectorReadSelection selected,
            ConnectorAccessorResolver accessors, Instant deadline, MetaCallDeadline budget) {
        // A declaration handle by itself is not permission to open a connector's live table.
        // Never turn a successfully committed CREATE into a retry because a physical role is absent.
        if (accessors.validateSelectedSourceOwner(index.catalogName(), selected).isEmpty()) {
            LOG.info("event=meta_scalar_original_source_unavailable index={} generation={}",
                    index.indexId(), index.generation());
            return;
        }
        var source = ScalarSelectedSource.capture(index, accessors, selected);
        var inventory = accessors.selectedScalarFiles(index.catalogName(), selected);
        if (inventory.size() > 2048) throw new IllegalArgumentException("Too many original scalar inputs");
        var ordered = new java.util.TreeMap<String, org.pangrova.indexing.build.DataFileInfo>();
        for (var file : inventory) {
            String name = org.pangrova.indexing.storage.IndexStorageLayout.sha256Prefix(file.filePath());
            if (ordered.putIfAbsent(name, file) != null) {
                throw new IllegalStateException("Selected scalar source files map to the same output");
            }
        }
        var files = List.copyOf(ordered.values());
        // A local receipt does not identify a provider generation/version, and cannot protect remote objects.
        var storage = files.isEmpty() ? null : accessors.resolve(index.catalogName()) instanceof
                org.pangrova.connector.api.index.LocalScalarOutput original ? original.createOnlyLocal(outputRoot).orElse(null) : null;
        if (!files.isEmpty() && storage == null) {
            LOG.info("event=meta_scalar_build_requires_provider_custody index={} generation={}",
                    index.indexId(), index.generation());
            return;
        }
        var reader = files.isEmpty() ? null : accessors.resolveColumnValueReader(index.catalogName(), selected, files);
        var claims = new MetaIndexBuildClaims(runtime);
        var result = builder.submitPublication(index, files, storage, reader, source.physicalOwner(), attempt -> {
            var session = claims.select(deadline, budget);
            var receipt = session.apply(index.indexId(), index.generation(), attempt.toString(),
                    IndexBuildClient.Action.ACQUIRE, deadline, budget);
            if (!receipt.accepted()) return Optional.empty();
            return Optional.of(new ScalarBuildPublication.Attempt() {
                private IndexBuildClient.Result owned = receipt;

                @Override
                public void pin(org.pangrova.connector.api.index.SnapshotPinOwner owner) {
                    if (!owner.indexId().equals(index.indexId()) || owner.generation() != index.generation()
                            || !owner.attemptId().equals(attempt.toString())) {
                        throw new IllegalStateException("Wrong physical source hold owner");
                    }
                    var provider = Optional.ofNullable(accessors.resolveSnapshotPinProvider()).orElseThrow(() ->
                            new IllegalStateException("No selected incarnation-fenced scalar snapshot provider"));
                    var id = UUID.fromString(index.indexId());
                    acceptOutput(session.client().reservePin(session.enrollment(), id, index.generation(), attempt,
                            selected.sourceIdentity(), source.physicalOwner().identity(), directory, deadline, budget));
                    provider.pinScalarSnapshot(index.catalogName(), index.schemaName(), index.tableName(),
                            index.buildSnapshotId(), owner, source.physicalOwner());
                    acceptOutput(session.client().confirmPin(session.enrollment(), id, index.generation(), attempt,
                            deadline, budget));
                }

                @Override
                public void drain() {
                    acceptOutput(session.client().drainPin(session.enrollment(), UUID.fromString(index.indexId()),
                            index.generation(), attempt, deadline, budget));
                }

                @Override
                public void heartbeat() {
                    var renewed = session.apply(index.indexId(), index.generation(), attempt.toString(),
                            IndexBuildClient.Action.HEARTBEAT, deadline, budget);
                    if (!renewed.accepted() || renewed.heartbeat().isEmpty() || renewed.revision() <= owned.revision()) {
                        throw new IllegalStateException("Index build lost its original ownership");
                    }
                    owned = renewed;
                }

                private void acceptOutput(IndexBuildClient.Result receipt) {
                    if (!receipt.accepted() || receipt.heartbeat().isEmpty() || receipt.revision() <= owned.revision()) {
                        throw new IllegalStateException("Original scalar output custody unconfirmed");
                    }
                    owned = receipt;
                }

                @Override
                public void reserve(String data, String path, long sequence) {
                    acceptOutput(session.client().reserve(session.enrollment(), UUID.fromString(index.indexId()),
                            index.generation(), attempt, sequence, data, path, deadline, budget));
                }

                @Override
                public void seal(BuildFileMapping value) {
                    if (!value.attemptId().equals(attempt) || !value.indexId().equals(index.indexId())) {
                        throw new IllegalStateException("Wrong original scalar writer");
                    }
                    var mapping = new org.pangrova.metastore.client.IndexPublication.Mapping(value.dataFilePath(),
                            value.indexFilePath(), value.rowCount(), value.indexSizeBytes(), value.checksum(),
                            index.buildSnapshotId(), value.sequenceNum());
                    acceptOutput(session.client().seal(session.enrollment(), UUID.fromString(index.indexId()),
                            index.generation(), attempt, mapping, deadline, budget));
                }

                @Override
                public void publish(List<BuildFileMapping> written) {
                    Instant at = Instant.now();
                    var mappings = java.util.stream.IntStream.range(0, written.size())
                            .mapToObj(i -> mapping(index, attempt, i, written.get(i), at)).toList();
                    var request = new IndexPublicationRequest(index.indexId(), selected.sourceIdentity(),
                            source.physicalOwner().identity(), index.generation(), index.buildSnapshotId(),
                            index.indexType().name(), IndexGenerationFormat.currentScalar(), files.size(),
                            index.updatedAt(), at);
                    new MetaScalarIndex(runtime).publish(session, attempt.toString(), owned, directory, request,
                            mappings, source, accessors, deadline, budget);
                }

                @Override
                public void release() {
                    // A closed statement cannot authorize more reads or a publication, but must release its own claim.
                    var until = MetaCallDeadline.absoluteAfter(CLEANUP_BUDGET);
                    var cleanup = MetaCallDeadline.start(until, CLEANUP_BUDGET);
                    if (!session.apply(index.indexId(), index.generation(), attempt.toString(),
                            IndexBuildClient.Action.RELEASE, until, cleanup).accepted()) {
                        throw new IllegalStateException("Original index build claim release unconfirmed");
                    }
                }
            });
        });
        result.whenComplete((outcome, failure) -> {
            if (failure != null || !outcome.isFullySuccessful()) {
                LOG.warn("event=meta_scalar_build_incomplete index={} generation={} outcome={}",
                        index.indexId(), index.generation(), outcome, failure);
            }
        });
    }

    private static IndexFileMapping mapping(IndexDescriptor index, UUID attempt, int sequence, BuildFileMapping file,
            Instant at) {
        if (!index.indexId().equals(file.indexId()) || !attempt.equals(file.attemptId())
                || file.sequenceNum() != sequence) throw new IllegalStateException("Invalid scalar writer transcript");
        return new IndexFileMapping(index.indexId(), file.dataFilePath(), file.indexFilePath(), file.rowCount(),
                file.indexSizeBytes(), file.checksum(), index.generation(), index.buildSnapshotId(), sequence, at, 0);
    }
}
