package org.pangrova.metadata.generation.jdbc;

import com.google.protobuf.ByteString;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.generation.api.execution.GenerationMultipart.State;
import org.pangrova.generation.api.execution.GenerationMultipart.Verification;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.ResourceUsage;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.GenerationExecutionFixtures;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.enums.MultipartPhase;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.protocol.v2.TabularOutputCohort;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Positive ordered receipt persistence; the metadata fixture is not a Native provider qualification. */
class PostgresGenerationMultipartJournalTest {
    private static final long PART = org.pangrova.generation.api.execution.GenerationMultipart.PART_BYTES;
    private static final long SIZE = PART + 137;
    private static final long BUDGET = 64L * 1024 * 1024;
    private static final GenerationJobKey KEY = new GenerationJobKey("multipart-tenant", "multipart-job");
    private static final String ROOT = "oss://test-bucket/native";
    private static final String SOURCE = "lake.raw.source";
    private static final String SNAPSHOT = "42";
    private static final String GENERATION = "g1";
    private static final String ARTIFACT = "training-dataset/" + "a".repeat(64);

    @Test
    void explicitRetryCannotReplayLostInitiation() throws Exception {
        verifyRecoveryFence(RecoveryPath.EXPLICIT);
    }

    @Test
    void expiredAttemptCannotReplayLostCompletion() throws Exception {
        verifyRecoveryFence(RecoveryPath.EXPIRED);
    }

    @Test
    void graphReissueCannotReplayLostCompletion() throws Exception {
        verifyRecoveryFence(RecoveryPath.GRAPH);
    }

    @Test
    void confirmedAbortCanBeReissued() throws Exception {
        verifyRecoveryFence(RecoveryPath.ABORTED);
    }

    private enum RecoveryPath { EXPLICIT, EXPIRED, GRAPH, ABORTED }

    private static void verifyRecoveryFence(RecoveryPath path) throws Exception {
        boolean expired = path != RecoveryPath.EXPLICIT;
        DataSource source = SharedPostgresContainer.isolatedDataSource("multipart_recovery");
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        var stores = GenerationAuthorityFixtures.artifacts();
        var job = job(now);
        var spec = specification(job);
        GenerationAuthorityFixtures.provision(source, KEY.tenantId(), spec.principal(), spec.authorizationScope());
        var builds = stores.builds(source);
        builds.createJob(job, spec, List.of(new GenerationPage(KEY.jobId(), "page-0", 0, 0, 0,
                GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 3)));
        var anchor = new GenerationExecutionFixtures(source).takeOwnership(KEY.tenantId(), KEY.jobId(), "coordinator", 1);
        var lease = builds.claimNextPage(KEY.tenantId(), KEY.jobId(), anchor, 1, Duration.ofMinutes(5), now)
                .orElseThrow();
        var journal = stores.multipart(source);
        var draft = new Draft(0, "b".repeat(64), SIZE);
        journal.reserve(lease, draft, now);
        // No initiation has been handed out, so a new attempt is still safe.
        assertThat(builds.retryPage(lease, now, "before initiate", now)).isTrue();
        var issued = builds.claimNextPage(KEY.tenantId(), KEY.jobId(), anchor, 1, Duration.ofMinutes(5), now)
                .orElseThrow();
        journal.reserve(issued, draft, now);
        journal.beginInitiation(issued, 0, now);
        if (expired) {
            String upload = "original";
            journal.recordUpload(issued, 0, upload, now);
            if (path == RecoveryPath.ABORTED) {
                journal.beginAbort(issued, 0, now);
                journal.recordAbort(issued, 0, upload, now);
                assertThat(builds.retryPage(issued, now, "confirmed abort", now)).isTrue();
                assertThat(builds.claimNextPage(KEY.tenantId(), KEY.jobId(), anchor, 1, Duration.ofMinutes(5), now))
                        .hasValueSatisfying(next -> assertThat(next.attemptId()).isEqualTo(2));
                return;
            }
            for (int part = 1; part <= 2; part++) {
                journal.beginPart(issued, 0, part, now);
                journal.recordPart(issued, 0, upload, new Part(part, draft.partSize(part), "etag-" + part), now);
            }
            journal.beginCompletion(issued, 0, now);
        } else {
            assertThat(builds.retryPage(issued, now, "lost initiation response", now)).isTrue();
        }
        var reopened = stores.builds(source);
        var later = expired ? issued.expiresAt().plusSeconds(1) : now;
        if (path == RecoveryPath.GRAPH) {
            var claim = new GenerationStageExecutionStore.PartitionClaim(
                    KEY, anchor, 0, 0, 0, 1, Duration.ofMinutes(5), later);
            assertThat(stores.stages(source).preparePartition(claim, part -> part.lease())).isEmpty();
        } else {
            assertThat(reopened.claimNextPage(KEY.tenantId(), KEY.jobId(), anchor, 1, Duration.ofMinutes(5), later))
                    .isEmpty();
        }
        assertThat(reopened.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().state())
                .isEqualTo(GenerationJobState.FAILED);
        try (var connection = source.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery(
                        "SELECT phase FROM artifact_multipart_transfers ORDER BY attempt_id")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("RESERVED");
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo(expired ? "COMPLETING" : "INITIATING");
            assertThat(rows.next()).isFalse();
        }
    }

    @Test
    void persistsOriginalMultipartMetadataAcrossRepositoryReopen() throws Exception {
        DataSource source = SharedPostgresContainer.isolatedDataSource("generation_multipart");
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        verify(source, new Receipts() {
            @Override public String initiate(String target) { return "fixture-original-upload"; }
            @Override public Part upload(String target, String upload, int number, long size) {
                return new Part(number, size, "fixture-part-" + number);
            }
            @Override public Completion complete(String target, String upload, List<Part> parts) {
                return new Completion("fixture-version", "fixture-final-etag");
            }
            @Override public Verification readback(String target, Completion completion, Draft draft) {
                return verification(target, completion, draft, draft.sha256());
            }
            @Override public void abort(String target, String upload) { }
        });
    }

    /** Local component qualification can supply actual original SDK responses instead of metadata fixtures. */
    interface Receipts {
        String initiate(String target) throws Exception;
        Part upload(String target, String upload, int number, long size) throws Exception;
        Completion complete(String target, String upload, List<Part> parts) throws Exception;
        Verification readback(String target, Completion completion, Draft draft) throws Exception;
        void abort(String target, String upload) throws Exception;
    }

    static void verify(DataSource source, Receipts provider) throws Exception {
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        var stores = GenerationAuthorityFixtures.artifacts();
        var job = job(now);
        var spec = specification(job);
        GenerationAuthorityFixtures.provision(source, KEY.tenantId(), spec.principal(), spec.authorizationScope());
        var builds = stores.builds(source);
        builds.createJob(job, spec, List.of(new GenerationPage(KEY.jobId(), "page-0", 0, 0, 0,
                GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 3)));
        var anchor = new GenerationExecutionFixtures(source).takeOwnership(KEY.tenantId(), KEY.jobId(), "coordinator", 1);
        var lease = builds.claimNextPage(KEY.tenantId(), KEY.jobId(), anchor, 1, Duration.ofMinutes(5), now)
                .orElseThrow();
        var journal = stores.multipart(source);
        var payloadDigest = Sha256Digests.sha256();
        payloadDigest.update("a".repeat(Math.toIntExact(PART)).getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        payloadDigest.update("b".repeat(137).getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        var draft = new Draft(0, HexFormat.of().formatHex(payloadDigest.digest()), SIZE);
        var reserved = journal.reserve(lease, draft, now);
        assertThat(reserved.phase()).isEqualTo(MultipartPhase.RESERVED);
        assertThat(journal.reserve(lease, draft, now)).isEqualTo(reserved);
        String target = reserved.targetUri();
        assertThat(target).startsWith(ROOT + "/attempt-").endsWith("/chunk-0/TABULAR_DATA-" + draft.sha256() + ".bin");

        assertThat(journal.beginInitiation(lease, 0, now).phase()).isEqualTo(MultipartPhase.INITIATING);
        var reopened = stores.multipart(source);
        assertThat(reopened.load(lease, 0, now).phase()).isEqualTo(MultipartPhase.INITIATING);
        String upload = provider.initiate(target);
        assertThat(reopened.recordUpload(lease, 0, upload, now).uploadId()).contains(upload);
        assertThat(reopened.beginPart(lease, 0, 1, now).phase()).isEqualTo(MultipartPhase.PART_ISSUED);
        Part first = provider.upload(target, upload, 1, draft.partSize(1));
        assertThat(reopened.recordPart(lease, 0, upload, first, now).acknowledgedParts()).isEqualTo(1);

        journal = stores.multipart(source);
        assertThat(journal.load(lease, 0, now).acknowledgedParts()).isEqualTo(1);
        assertThat(journal.partsAfter(lease, 0, 0, now)).containsExactly(first);
        assertThat(journal.recordPart(lease, 0, upload, first, now).acknowledgedParts()).isEqualTo(1);
        assertThat(journal.beginPart(lease, 0, 2, now).phase()).isEqualTo(MultipartPhase.PART_ISSUED);
        Part second = provider.upload(target, upload, 2, draft.partSize(2));
        assertThat(journal.recordPart(lease, 0, upload, second, now).acknowledgedParts()).isEqualTo(2);
        assertThat(journal.partsAfter(lease, 0, 1, now)).containsExactly(second);
        assertThat(journal.beginCompletion(lease, 0, now).phase()).isEqualTo(MultipartPhase.COMPLETING);

        reopened = stores.multipart(source);
        assertThat(reopened.load(lease, 0, now).completion()).isEmpty();
        var parts = reopened.partsAfter(lease, 0, 0, now);
        assertThat(parts).containsExactly(first, second);
        Completion completion = provider.complete(target, upload, parts);
        assertThat(reopened.recordCompletion(lease, 0, upload, completion, now).phase()).isEqualTo(MultipartPhase.COMPLETED);
        var complete = stores.multipart(source).load(lease, 0, now);
        assertThat(complete.completion()).contains(completion);
        assertThat(reopened.recordCompletion(lease, 0, upload, completion, now)).isEqualTo(complete);
        assertThat(complete.verification()).isEmpty();
        var observed = provider.readback(target, completion, draft);
        var verified = reopened.recordVerified(lease, 0, observed, now);
        assertThat(verified.verification()).contains(observed);
        assertThat(stores.multipart(source).load(lease, 0, now)).isEqualTo(verified);
        assertThat(reopened.recordVerified(lease, 0, observed, now)).isEqualTo(verified);

        var other = journal.reserve(lease, new Draft(1, draft.sha256(), SIZE), now);
        journal.beginInitiation(lease, 1, now);
        String abandoned = provider.initiate(other.targetUri());
        journal.recordUpload(lease, 1, abandoned, now);
        assertThat(journal.beginAbort(lease, 1, now).phase()).isEqualTo(MultipartPhase.ABORTING);
        provider.abort(other.targetUri(), abandoned);
        assertThat(stores.multipart(source).recordAbort(lease, 1, abandoned, now).phase()).isEqualTo(MultipartPhase.ABORTED);
        assertThat(stores.multipart(source).load(lease, 1, now).phase()).isEqualTo(MultipartPhase.ABORTED);

        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().completedPages()).isZero();
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().state()).isEqualTo(GenerationJobState.RUNNING);
        adopt(builds, job, lease, now, verified, 1);
    }

    static Verification verification(String target, Completion completion, Draft draft, String observedSha256) {
        return new Verification(new ExactObjectRevision(StorageType.OSS, "c".repeat(64),
                java.net.URI.create(target).getRawPath().substring(1), completion.versionId(),
                draft.sizeBytes()), observedSha256);
    }

    /** Positive metadata adoption, separate from the actual Native report producer qualification. */
    static void adopt(PostgresGenerationJobStore builds, GenerationJob job, GenerationLease lease,
            Instant now, State verified, long rowCount) {
        var original = verified.verification().orElseThrow().revision();
        var draft = verified.draft();
        var output = new GenerationOutput("ordinary-output", verified.targetUri(), "TABULAR_DATA", lease.pageId(),
                draft.ordinal(), GenerationOutputScope.WORK_UNIT, draft.sizeBytes(), rowCount,
                draft.sha256(), "", "", java.util.Optional.of(original));
        var work = ArtifactWorkReport.newBuilder().setJobId(KEY.executionId()).setPageId(lease.pageId())
                .setFencingToken(lease.fencingToken()).setSourceId(job.sourceId()).setSourceSnapshot(job.sourceSnapshot())
                .setStagingGeneration(job.stagingGeneration())
                .setTabularOutputSchemaSha256(ByteString.copyFrom(HexFormat.of().parseHex(job.schemaSha256())))
                .setUsage(ResourceUsage.newBuilder().setSpillBytes(draft.sizeBytes())
                        .setObjectStoreWriteBytes(draft.sizeBytes()))
                .addOutputs(ArtifactObject.newBuilder().setObjectId(output.objectId())
                        .setOpaqueUri(output.opaqueUri()).setObjectRole(output.objectRole())
                        .setSourceObjectId(output.sourceObjectId()).setOrdinal(output.ordinal())
                        .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT)
                        .setSizeBytes(output.sizeBytes()).setRowCount(output.rowCount())
                        .setChecksum(checksum(output.checksumSha256()))
                        .setExactRevision(ObjectRevisionCodec.encode(original)));
        work.setReportChecksum(checksum(Sha256Digests.sha256Hex(work.build().toByteArray())));
        var owner = GenerationExecutionOwner.from(lease.executionAnchor());
        byte[] report = TaskReport.newBuilder().setState(TaskState.TASK_STATE_FINISHED)
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(KEY.executionId())
                        .setStageId(lease.stageId()).setPartitionId(lease.partitionId())
                        .setAttemptId(lease.attemptId()).setFencingToken(lease.fencingToken())
                        .setControlEpoch(lease.ownerEpoch())
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken())))
                .setArtifactWork(work).build().toByteArray();
        var completion = new GenerationPageCompletion(KEY.tenantId(), KEY.jobId(), lease.pageId(),
                lease.fencingToken(), lease.ownerEpoch(), report, Sha256Digests.sha256Hex(report),
                List.of(output), now, owner);
        assertThat(builds.completePage(completion)).isTrue();
        assertThat(builds.completePage(completion)).isTrue();
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().completedPages()).isEqualTo(1);
        assertThat(builds.findJob(KEY.tenantId(), KEY.jobId()).orElseThrow().state())
                .isEqualTo(GenerationJobState.READY_TO_PUBLISH);
        assertThat(builds.loadCompleteOutputs(KEY.tenantId(), KEY.jobId())).containsExactly(output);
    }

    private static io.substrait.proto.NamedStruct schema() {
        return io.substrait.proto.NamedStruct.newBuilder().addNames("label")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().addTypes(
                        io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()))).build();
    }

    private static GenerationJob job(Instant now) {
        String schemaDigest = Sha256Digests.sha256Hex(schema().toByteArray());
        return new GenerationJob(KEY.tenantId(), KEY.jobId(), ARTIFACT, GenerationOutputTypeIds.TABULAR_EXPORT,
                GENERATION, SOURCE, SNAPSHOT, GenerationExecutionKind.EXPORT,
                GenerationDependencySet.sourceSnapshotWithOutputSchema(SOURCE, SNAPSHOT, schemaDigest),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, ROOT, "pangrova.tabular-export.arrow-stream",
                1, 0, schemaDigest, "native-fixture", "", "multipart-fixture", 1, 0,
                GenerationJobState.QUEUED, 0, now, now, now);
    }

    private static GenerationDispatchSpec specification(GenerationJob job) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogIncarnationId("catalog-instance").setCatalogRevision(1)
                .setConfigurationFingerprint(checksum("b".repeat(64)));
        var storage = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(ROOT)
                .setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                .setExactRevisionScopeSha256(ByteString.copyFrom(HexFormat.of().parseHex("c".repeat(64))));
        var target = ArtifactWriteBinding.newBuilder().setArtifactId(ARTIFACT).setArtifactType(job.artifactType())
                .setGeneration(GENERATION).setSourceId(SOURCE).setSourceSnapshot(SNAPSHOT).setStagingUri(ROOT)
                .setFormat(ArtifactFormatRef.newBuilder().setFormatId(job.formatId()).setMajorVersion(1)
                        .setSchemaSha256(ByteString.copyFrom(HexFormat.of().parseHex(job.schemaSha256())))
                        .setWriterBuildId(job.writerBuildId()))
                .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT)
                .setEmptyPartitionPolicy(ArtifactEmptyPartitionPolicy.ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS)
                .setTabularOutputCohort(TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1)
                .setStorageAuthority(storage).setTabularOutputSchema(schema())
                .setDependencySetChecksum(checksum(job.dependencySet().sha256()));
        job.dependencySet().dependencies().forEach(dep -> target.addDependencies(
                ArtifactDependency.newBuilder().setKind(dep.kind()).setId(dep.id()).setVersion(dep.version())));
        var bindings = OperatorBindingSet.newBuilder().addBindings(OperatorBinding.newBuilder()
                .setOutputArtifact(target).setResources(OperatorResourceRequirement.newBuilder()
                        .setObjectStoreWriteBytes(BUDGET))).build().toByteArray();
        var stage = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                new byte[]{1}, GenerationStageTemplate.of(bindings, List.of(), List.of()),
                List.of(), List.of(), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, GenerationGraphPurpose.RELATIONAL_EXPORT,
                List.of(stage), List.of(), List.of());
        var table = new QualifiedTableName("lake", "raw", "source");
        return new GenerationDispatchSpec(KEY.jobId(), graph, KEY.tenantId(), "multipart-principal",
                DeferredAuthorizationScope.raw(table, Set.of("label"), table), BUDGET, 1, BUDGET, 60_000);
    }

    private static Checksum checksum(String digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(digest))).build();
    }
}
