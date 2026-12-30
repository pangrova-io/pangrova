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
record MetaScalarBuild(CoordinatorMetaRuntime runtime, IndexBuildCoordinator builder) {
    private static final Logger LOG = LoggerFactory.getLogger(MetaScalarBuild.class);
    private static final Duration CLEANUP_BUDGET = Duration.ofSeconds(5);

    void submit(IndexDescriptor index, IndexAuthorityClient.Directory directory, ConnectorReadSelection selected,
            ConnectorAccessorResolver accessors, Instant deadline, MetaCallDeadline budget) {
        var source = ScalarSelectedSource.capture(index, accessors, selected);
        var files = accessors.selectedScalarFiles(index.catalogName(), selected);
        // A local artifact must not become READY if an unrelated orphan collector can still delete it.
        // The current Meta publication command fences source and claim, not pre-write artifact custody.
        if (!files.isEmpty()) {
            LOG.info("event=meta_scalar_build_requires_artifact_custody index={} generation={}",
                    index.indexId(), index.generation());
            return;
        }
        var claims = new MetaIndexBuildClaims(runtime);
        var result = builder.submitPublication(index, files, null, null, source.physicalOwner(), attempt -> {
            var session = claims.select(deadline, budget);
            var receipt = session.apply(index.indexId(), index.generation(), attempt.toString(),
                    IndexBuildClient.Action.ACQUIRE, deadline, budget);
            if (!receipt.accepted()) return Optional.empty();
            return Optional.of(new ScalarBuildPublication.Attempt() {
                private IndexBuildClient.Result owned = receipt;

                @Override
                public void heartbeat() {
                    var renewed = session.apply(index.indexId(), index.generation(), attempt.toString(),
                            IndexBuildClient.Action.HEARTBEAT, deadline, budget);
                    if (!renewed.accepted() || renewed.heartbeat().isEmpty() || renewed.revision() <= owned.revision()) {
                        throw new IllegalStateException("Index build lost its original ownership");
                    }
                    owned = renewed;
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
