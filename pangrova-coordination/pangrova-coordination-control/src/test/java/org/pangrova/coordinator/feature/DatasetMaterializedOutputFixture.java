package org.pangrova.coordinator.feature;

import com.google.protobuf.ByteString;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.protocol.substrait.TrainingReadContract;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.ResourceUsage;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.query.api.session.QuerySession;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.coordinator.feature.enums.MaterializedReadAdmission;

/** Real Arrow IPC bytes and PostgreSQL control-plane publication; the Worker report is a positive protocol fixture. */
final class DatasetMaterializedOutputFixture {
    private DatasetMaterializedOutputFixture() {}

    static void verify(DataSource db, GenerationJobStore jobs, TrainingDatasetLifecycleStore lifecycle,
            TrainingDatasetStatementService statements, Key key, QuerySession session, GenerationJob job)
            throws Exception {
        assertThat(jobs.loadAuthorizedDispatchSpec(job.tenantId(), job.jobId()).stageGraph().stages()).hasSize(1);
        var schema = lifecycle.find(key).orElseThrow().definition().outputSchemaSha256();
        var output = publishOutput(db, jobs, job, schema);
        var published = statements.publishMaterializedQualificationCandidate(key, session);
        assertThat(published.state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(published.published().orElseThrow().rowCount()).isEqualTo(3);
        String manifest = published.readManifestSha256().orElseThrow();
        assertThatThrownBy(() -> statements.publishedPage(key, session, manifest, 1, 3, 64 << 20, 256))
                .hasMessageContaining("no public description");
        var page = statements.publishedPage(key, session, manifest, 1, 3, 64 << 20, 256,
                MaterializedReadAdmission.QUALIFICATION);
        assertThat(page.sourceSnapshots()).containsExactlyInAnyOrderEntriesOf(
                Map.of("lake.raw.a", "42", "lake.raw.b", "17"));
        var next = TrainingDatasetReadPlan.nextPage(page, 1, 3, List.of("id"));
        assertThat(next.stop()).isEqualTo(3);
        assertThat(next.fullObjectBytes()).isEqualTo(output.sizeBytes());
        var plan = TrainingDatasetReadPlan.create(page, "qualification-output-read", 1, 3, List.of("id"));
        assertThat(plan.objectBytes()).isEqualTo(output.sizeBytes());
        var wire = io.substrait.proto.Plan.parseFrom(plan.bytes());
        var detail = wire.getRelations(0).getRoot().getInput().getExtensionLeaf().getDetail()
                .unpack(RelationDetailEnvelope.class).getTrainingRead();
        assertThat(TrainingReadContract.validate(detail).getNamesList()).containsExactly("id");
        assertThat(detail.getObjectRangesList()).singleElement().satisfies(range -> {
            assertThat(range.getStartRow()).isOne();
            assertThat(range.getStopRow()).isEqualTo(3);
            assertThat(range.getObject().getOpaqueUri()).isEqualTo(output.opaqueUri());
            assertThat(HexFormat.of().formatHex(range.getObject().getChecksum().getDigest().toByteArray()))
                    .isEqualTo(output.checksumSha256());
        });
        verifyIpc(output);
        verifyOrdinaryReadLifecycle(db, lifecycle, key, session, manifest, published.intent().orElseThrow());
    }

    private static GenerationOutput publishOutput(DataSource db, GenerationJobStore jobs, GenerationJob job,
            String schema) throws Exception {
        try (var executions = new CoordinatorGenerationExecutionFixtures(db)) {
            var anchor = executions.takeOwnership(job.tenantId(), job.jobId(), "qualification-worker-owner", 1);
            var lease = jobs.claimNextPage(job.tenantId(), job.jobId(), anchor, 1,
                    Duration.ofSeconds(30), Instant.now()).orElseThrow();
            assertThat(lease.kind()).isEqualTo(GenerationPageKind.RELATIONAL_PARTITION);
            assertThat(lease.splits()).hasSize(2);
            var owner = executions.reportedOwner(job.tenantId(), job.jobId(), 1);
            var output = generateIpc(job, lease);
            byte[] report = report(job, lease, owner, schema, output);
            assertThat(jobs.completePage(new GenerationPageCompletion(job.tenantId(), job.jobId(), lease.pageId(),
                    lease.fencingToken(), lease.ownerEpoch(), report, Sha256Digests.sha256Hex(report),
                    List.of(output), Instant.now(), owner))).isTrue();
            var publisher = executions.takeOwnership(job.tenantId(), job.jobId(), "qualification-publisher", 2);
            var claim = jobs.claimReadyForPublication(job.tenantId(), job.jobId(), publisher, 2,
                    Duration.ofSeconds(30), Instant.now()).orElseThrow();
            ModelAuthorityFixtures.artifacts().tabularPublications(db)
                    .publishClaimed(claim, "qualification-publisher", 2, Instant.now());
            var manifest = jobs.findPublishedGeneration(job.tenantId(), job.artifactId(), job.stagingGeneration(),
                    job.sourceSnapshot()).orElseThrow();
            assertThat(manifest.rowCount()).isEqualTo(3);
            assertThat(jobs.loadCompleteOutputs(job.tenantId(), job.jobId())).containsExactly(output);
            executions.ownership("qualification-publisher").release(new GenerationJobKey(job.tenantId(), job.jobId()));
            return output;
        }
    }

    private static GenerationOutput generateIpc(GenerationJob job, GenerationLease lease) throws Exception {
        Path directory = Path.of(URI.create(job.stagingUri()));
        Files.createDirectories(directory);
        Path path = directory.resolve("qualification-output.arrow");
        try (var allocator = new RootAllocator(1 << 20);
                var values = new BigIntVector("id", allocator);
                var root = VectorSchemaRoot.of(values);
                var stream = Files.newOutputStream(path);
                var writer = new ArrowStreamWriter(root, null, stream)) {
            values.allocateNew(3);
            values.setSafe(0, 10);
            values.setSafe(1, 20);
            values.setSafe(2, 30);
            root.setRowCount(3);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        byte[] bytes = Files.readAllBytes(path);
        return new GenerationOutput("qualification-output", job.stagingUri() + "/qualification-output.arrow",
                "TABULAR_DATA", lease.pageId(), 0, GenerationOutputScope.WORK_UNIT,
                bytes.length, 3, Sha256Digests.sha256Hex(bytes), "", "");
    }

    private static void verifyIpc(GenerationOutput output) throws Exception {
        Path path = Path.of(URI.create(output.opaqueUri()));
        assertThat(Sha256Digests.sha256Hex(Files.readAllBytes(path))).isEqualTo(output.checksumSha256());
        try (var allocator = new RootAllocator(1 << 20);
                var input = Files.newInputStream(path);
                var reader = new ArrowStreamReader(input, allocator)) {
            assertThat(reader.loadNextBatch()).isTrue();
            var values = (BigIntVector) reader.getVectorSchemaRoot().getVector("id");
            assertThat(values.getValueCount()).isEqualTo(3);
            assertThat(values.get(1)).isEqualTo(20L);
            assertThat(values.get(2)).isEqualTo(30L);
            assertThat(reader.loadNextBatch()).isFalse();
        }
    }

    private static byte[] report(GenerationJob job, GenerationLease lease, GenerationExecutionOwner owner,
            String schema, GenerationOutput output) {
        String execution = new GenerationJobKey(job.tenantId(), job.jobId()).executionId();
        var work = ArtifactWorkReport.newBuilder().setJobId(execution).setPageId(lease.pageId())
                .setFencingToken(lease.fencingToken()).setSourceId(job.sourceId())
                .setSourceSnapshot(job.sourceSnapshot()).setStagingGeneration(job.stagingGeneration())
                .setTabularOutputSchemaSha256(ByteString.copyFrom(HexFormat.of().parseHex(schema)))
                .addOutputs(ArtifactObject.newBuilder().setObjectId(output.objectId()).setOpaqueUri(output.opaqueUri())
                        .setObjectRole(output.objectRole()).setSourceObjectId(output.sourceObjectId())
                        .setOrdinal(output.ordinal()).setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT)
                        .setSizeBytes(output.sizeBytes()).setRowCount(output.rowCount())
                        .setChecksum(checksum(HexFormat.of().parseHex(output.checksumSha256()))))
                .setUsage(ResourceUsage.newBuilder().setSpillBytes(output.sizeBytes())
                        .setObjectStoreWriteBytes(output.sizeBytes()));
        work.setReportChecksum(checksum(Sha256Digests.sha256().digest(work.build().toByteArray())));
        return TaskReport.newBuilder().setState(TaskState.TASK_STATE_FINISHED)
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(execution)
                        .setStageId(lease.stageId()).setPartitionId(lease.partitionId()).setAttemptId(lease.attemptId())
                        .setFencingToken(lease.fencingToken()).setControlEpoch(lease.ownerEpoch())
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken())))
                .setArtifactWork(work).build().toByteArray();
    }

    private static Checksum checksum(byte[] bytes) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(bytes)).build();
    }

    private static void verifyOrdinaryReadLifecycle(DataSource db, TrainingDatasetLifecycleStore lifecycle,
            Key key, QuerySession session, String manifest, TrainingDatasetLifecycleStore.Intent intent) throws Exception {
        var anchors = new JdbcExecutionAnchorStore(db);
        String readId = "qualification-output-read";
        var anchor = anchors.tryAcquireLimitedQuery(readId, "coordinator", "qualification", Duration.ofMinutes(1),
                session.tenantId(), 4).orElseThrow().anchor();
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        var request = new ReadRequest(key, manifest, session.userIdentity().principal(), readId, 1, 3,
                List.of("id"), "fixture-worker", "fixture-incarnation", anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken(), now.plusSeconds(30));
        assertThat(lifecycle.prepareMaterializedQualificationRead(request, intent, now).state())
                .isEqualTo(TrainingDatasetReadState.PREPARING);
        assertThat(lifecycle.prepareMaterializedQualificationRead(request, intent, now))
                .isEqualTo(lifecycle.findRead(session.tenantId(), readId).orElseThrow());
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "SELECT read_purpose,qualification_manifest_sha256 FROM training_dataset_read_leases WHERE read_id=?")) {
            statement.setString(1, readId);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("MATERIALIZED_QUALIFICATION");
                assertThat(rows.getString(2)).isNull();
            }
        }
        assertThat(lifecycle.activateRead(request, now)).isTrue();
        assertThat(lifecycle.findReads(List.of(TrainingDatasetLifecycleStore.ReadIdentity.of(request))))
                .hasSize(1);
        assertThat(lifecycle.findReadByExecution(readId).orElseThrow().state()).isEqualTo(TrainingDatasetReadState.ACTIVE);
        assertThat(lifecycle.requestClose(session.tenantId(), readId, session.userIdentity().principal(), now)
                .orElseThrow().state()).isEqualTo(TrainingDatasetReadState.CLOSING);
        // A restarted owner only has the exact durable records. Apply bounded expiry
        // to one already ACTIVE and one PREPARING read, keeping the live read open.
        var first = prepareFixtureRead(anchors, lifecycle, key, session, manifest, intent, now, "expired-active", 10);
        var second = prepareFixtureRead(anchors, lifecycle, key, session, manifest, intent, now, "expired-preparing", 20);
        var live = prepareFixtureRead(anchors, lifecycle, key, session, manifest, intent, now, "live-read", 45);
        assertThat(lifecycle.activateRead(first, now)).isTrue();
        assertThat(lifecycle.activateRead(live, now)).isTrue();
        var artifacts = ModelAuthorityFixtures.artifacts();
        var restarted = new org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore(
                db, artifacts.builds(db), artifacts.authority(),
                new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence());
        assertThat(restarted.requestExpiredDataReads(1, now.plusSeconds(25)))
                .containsExactly(TrainingDatasetLifecycleStore.ReadIdentity.of(first));
        assertThat(restarted.requestExpiredDataReads(1, now.plusSeconds(25)))
                .containsExactly(TrainingDatasetLifecycleStore.ReadIdentity.of(second));
        assertThat(restarted.requestExpiredDataReads(1, now.plusSeconds(25))).isEmpty();
        var replay = restarted.closingDataReads(Optional.empty(), 32);
        assertThat(replay.identities()).containsExactly(TrainingDatasetLifecycleStore.ReadIdentity.of(first),
                TrainingDatasetLifecycleStore.ReadIdentity.of(second),
                TrainingDatasetLifecycleStore.ReadIdentity.of(request));
        assertThat(replay.next()).isEmpty();
        assertThat(restarted.findReadByExecution(first.readId()).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.CLOSING);
        assertThat(restarted.findReadByExecution(second.readId()).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.CLOSING);
        assertThat(restarted.findReadByExecution(live.readId()).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.ACTIVE);
        // No real Worker drain is produced by this control-plane fixture. Do not claim DRAINED or release a source pin.
        assertThat(lifecycle.retire(key, now).state()).isEqualTo(TrainingDatasetState.RETIRING);
        assertThat(lifecycle.claimSourceReleases(key, now)).isEmpty();
        assertThat(lifecycle.sourceHolds(key)).hasSize(2).allSatisfy(member ->
                assertThat(member.state()).isEqualTo(org.pangrova.ai.control.enums.TrainingDatasetPinState.PINNED));
    }

    private static ReadRequest prepareFixtureRead(JdbcExecutionAnchorStore anchors,
            TrainingDatasetLifecycleStore lifecycle, Key key, QuerySession session, String manifest,
            TrainingDatasetLifecycleStore.Intent intent, Instant now, String readId, int seconds) {
        var anchor = anchors.tryAcquireLimitedQuery(readId, "coordinator", "qualification", Duration.ofMinutes(1),
                session.tenantId(), 4).orElseThrow().anchor();
        var request = new ReadRequest(key, manifest, session.userIdentity().principal(), readId, 1, 3,
                List.of("id"), "fixture-worker", "fixture-incarnation", anchor.ownerId(),
                anchor.ownerIncarnation(), anchor.fencingToken(), now.plusSeconds(seconds));
        assertThat(lifecycle.prepareMaterializedQualificationRead(request, intent, now).state())
                .isEqualTo(TrainingDatasetReadState.PREPARING);
        return request;
    }
}
