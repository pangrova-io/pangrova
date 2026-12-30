package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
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
record MetaScalarBuild(CoordinatorMetaRuntime runtime, IndexBuildCoordinator builder,Optional<MetaIndexSnapshotPeer> referencePeer,
        org.pangrova.metadata.api.catalog.CatalogDescriptor catalog,org.pangrova.security.api.secret.SecretResolver secrets) {
    private static final Logger LOG = LoggerFactory.getLogger(MetaScalarBuild.class);
    private static final Duration CLEANUP_BUDGET = Duration.ofSeconds(5);

    java.util.concurrent.CompletableFuture<org.pangrova.indexing.build.IndexBuildResult> submit(
            IndexDescriptor index,
            IndexAuthorityClient.Directory directory,
            MetaScalarOriginal original,
            MetaScalarObjectWrite.Output output,
            Instant deadline,
            MetaCallDeadline budget) {
        var selected = original.selection();
        var physical = selected.physicalOwner().orElseThrow();
        var files = original.files();
        var reader = original.reader(index.columnNames());
        var claims = new MetaIndexBuildClaims(runtime);
        var result =
                builder.submitPublication(
                        index,
                        files,
                        output.files(),
                        reader,
                        physical,
                        attempt -> {
                            var session = claims.select(deadline, budget);
                            var receipt =
                                    session.apply(
                                            index.indexId(),
                                            index.generation(),
                                            attempt.toString(),
                                            IndexBuildClient.Action.ACQUIRE,
                                            deadline,
                                            budget);
                            if (!receipt.accepted()) return Optional.empty();
                            var holder =
                                    new ScalarBuildPublication.Attempt() {
                                        private IndexBuildClient.Result owned = receipt;

                                        @Override
                                        public void pin(
                                                org.pangrova.connector.api.index.SnapshotPinOwner
                                                        owner) {
                                            if (!owner.indexId().equals(index.indexId())
                                                    || owner.generation() != index.generation()
                                                    || !owner.attemptId()
                                                            .equals(attempt.toString())) {
                                                throw new IllegalStateException(
                                                        "Wrong physical source hold owner");
                                            }
                                            var id = UUID.fromString(index.indexId());
                                            acceptOutput(
                                                    session.client()
                                                            .reservePin(
                                                                    session.enrollment(),
                                                                    id,
                                                                    index.generation(),
                                                                    attempt,
                                                                    selected.sourceIdentity(),
                                                                    physical.identity(),
                                                                    directory,
                                                                    deadline,
                                                                    budget));
                                            var through = original.protect(deadline);
                                            acceptOutput(
                                                    session.client()
                                                            .confirmCoveredPin(
                                                                    session.enrollment(),
                                                                    id,
                                                                    index.generation(),
                                                                    attempt,
                                                                    original.input()
                                                                            .signedRosterSha256()
                                                                            .orElseThrow(),
                                                                    through,
                                                                    deadline,
                                                                    budget));
                                            if(referencePeer.isPresent()){
                                                var generation=new IndexAuthorityClient.Generation(id,index.generation());
                                                long claimAndPin=owned.revision();
                                                try{
                                                    var start=MetaIndexSnapshotRefTransfer.attach(original,directory,generation,attempt,claimAndPin,
                                                            claimAndPin,session,catalog,secrets,deadline,budget).orElseThrow(() ->
                                                            new IllegalStateException("No new qualified Iceberg tag could be reserved"));
                                                    var receipt=referencePeer.orElseThrow().verify(directory.scope(),start,budget);
                                                    MetaIndexSnapshotRefTransfer.publish(original.objects().access(),directory.scope(),start,receipt,deadline,budget);
                                                }catch(java.io.IOException failure){
                                                    throw new IllegalStateException("Original index snapshot tag was not committed",failure);
                                                }
                                            }
                                        }

                                        @Override
                                        public void drain() {
                                            acceptOutput(
                                                    session.client()
                                                            .drainPin(
                                                                    session.enrollment(),
                                                                    UUID.fromString(
                                                                            index.indexId()),
                                                                    index.generation(),
                                                                    attempt,
                                                                    deadline,
                                                                    budget));
                                        }

                                        @Override
                                        public void heartbeat() {
                                            var renewed =
                                                    session.apply(
                                                            index.indexId(),
                                                            index.generation(),
                                                            attempt.toString(),
                                                            IndexBuildClient.Action.HEARTBEAT,
                                                            deadline,
                                                            budget);
                                            if (!renewed.accepted()
                                                    || renewed.heartbeat().isEmpty()
                                                    || renewed.revision() <= owned.revision()) {
                                                throw new IllegalStateException(
                                                        "Index build lost its original ownership");
                                            }
                                            owned = renewed;
                                        }

                                        private void acceptOutput(IndexBuildClient.Result receipt) {
                                            if (!receipt.accepted()
                                                    || receipt.heartbeat().isEmpty()
                                                    || receipt.revision() <= owned.revision()) {
                                                throw new IllegalStateException(
                                                        "Original scalar output custody unconfirmed");
                                            }
                                            owned = receipt;
                                        }

                                        @Override
                                        public void reserve(
                                                String data, String path, long sequence) {
                                            acceptOutput(
                                                    session.client()
                                                            .reserve(
                                                                    session.enrollment(),
                                                                    UUID.fromString(
                                                                            index.indexId()),
                                                                    index.generation(),
                                                                    attempt,
                                                                    sequence,
                                                                    data,
                                                                    path,
                                                                    deadline,
                                                                    budget));
                                            output.custody()
                                                    .ifPresent(
                                                            c -> c.reserve(data, path, sequence));
                                        }

                                        @Override
                                        public void seal(BuildFileMapping value) {
                                            if (!value.attemptId().equals(attempt)
                                                    || !value.indexId().equals(index.indexId())) {
                                                throw new IllegalStateException(
                                                        "Wrong original scalar writer");
                                            }
                                            var mapping =
                                                    new org.pangrova.metastore.client
                                                            .IndexPublication.Mapping(
                                                            value.dataFilePath(),
                                                            value.indexFilePath(),
                                                            value.rowCount(),
                                                            value.indexSizeBytes(),
                                                            value.checksum(),
                                                            index.buildSnapshotId(),
                                                            value.sequenceNum(),
                                                            output.custody()
                                                                    .map(
                                                                            c ->
                                                                                    c.confirmed(
                                                                                            value
                                                                                                    .indexFilePath(),
                                                                                            value
                                                                                                    .indexSizeBytes(),
                                                                                            value
                                                                                                    .checksum())));
                                            acceptOutput(
                                                    session.client()
                                                            .seal(
                                                                    session.enrollment(),
                                                                    UUID.fromString(
                                                                            index.indexId()),
                                                                    index.generation(),
                                                                    attempt,
                                                                    mapping,
                                                                    deadline,
                                                                    budget));
                                        }

                                        @Override
                                        public void publish(List<BuildFileMapping> written) {
                                            Instant at = Instant.now();
                                            var mappings =
                                                    java.util.stream.IntStream.range(
                                                                    0, written.size())
                                                            .mapToObj(
                                                                    i ->
                                                                            mapping(
                                                                                    index,
                                                                                    attempt,
                                                                                    i,
                                                                                    written.get(i),
                                                                                    at,
                                                                                    directory
                                                                                            .scope(),
                                                                                    output
                                                                                            .custody()))
                                                            .toList();
                                            var request =
                                                    new IndexPublicationRequest(
                                                            index.indexId(),
                                                            selected.sourceIdentity(),
                                                            physical.identity(),
                                                            index.generation(),
                                                            index.buildSnapshotId(),
                                                            index.indexType().name(),
                                                            IndexGenerationFormat.currentScalar(),
                                                            files.size(),
                                                            index.updatedAt(),
                                                            at);
                                            new MetaScalarIndex(runtime)
                                                    .publish(
                                                            session,
                                                            attempt.toString(),
                                                            owned,
                                                            directory,
                                                            request,
                                                            mappings,
                                                            original,
                                                            deadline,
                                                            budget);
                                        }

                                        @Override
                                        public void release() {
                                            // A closed statement cannot authorize more reads or a
                                            // publication, but must release its own claim.
                                            var until =
                                                    MetaCallDeadline.absoluteAfter(CLEANUP_BUDGET);
                                            var cleanup =
                                                    MetaCallDeadline.start(until, CLEANUP_BUDGET);
                                            if (!session.apply(
                                                            index.indexId(),
                                                            index.generation(),
                                                            attempt.toString(),
                                                            IndexBuildClient.Action.RELEASE,
                                                            until,
                                                            cleanup)
                                                    .accepted()) {
                                                throw new IllegalStateException(
                                                        "Original index build claim release unconfirmed");
                                            }
                                        }
                                    };
                            output.custody()
                                    .ifPresent(
                                            c ->
                                                    c.bind(
                                                            session,
                                                            UUID.fromString(index.indexId()),
                                                            index.generation(),
                                                            attempt,
                                                            deadline,
                                                            budget,
                                                            holder::acceptOutput));
                            return Optional.of(holder);
                        });
        result.whenComplete((outcome, failure) -> {
            if (failure != null || !outcome.isFullySuccessful()) {
                LOG.warn("event=meta_scalar_build_incomplete index={} generation={} outcome={}",
                        index.indexId(), index.generation(), outcome, failure);
            }
        });
        return result;
    }

    private static IndexFileMapping mapping(
            IndexDescriptor index,
            UUID attempt,
            int sequence,
            BuildFileMapping file,
            Instant at,
            IndexAuthorityClient.Scope scope,
            Optional<MetaScalarObjectWrite> custody) {
        if (!index.indexId().equals(file.indexId()) || !attempt.equals(file.attemptId())
                || file.sequenceNum() != sequence) throw new IllegalStateException("Invalid scalar writer transcript");
        Optional<ExactObjectRevision> original =
                custody.map(
                        c ->
                                c.confirmed(
                                        file.indexFilePath(),
                                        file.indexSizeBytes(),
                                        file.checksum()));
        return new IndexFileMapping(
                index.indexId(),
                file.dataFilePath(),
                file.indexFilePath(),
                file.rowCount(),
                file.indexSizeBytes(),
                file.checksum(),
                index.generation(),
                index.buildSnapshotId(),
                sequence,
                at,
                0,
                original,
                original.isPresent() ? scope.incarnation() : "",
                original.isPresent() ? scope.catalogRevision() : 0);
    }
}
