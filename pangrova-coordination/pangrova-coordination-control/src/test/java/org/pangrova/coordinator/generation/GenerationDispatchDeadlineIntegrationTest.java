package org.pangrova.coordinator.generation;

import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;

import org.pangrova.generation.submission.GenerationDispatchSpecFactory;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.planner.generation.GenerationPlan;
import org.pangrova.planner.generation.VectorGenerationPlanBuilder;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.testing.testkit.ContainerTestBase;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual PostgreSQL claims and canonical planner/binding contracts, without a Worker substitute. */
class GenerationDispatchDeadlineIntegrationTest extends ContainerTestBase {

    private org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures executions;

    @org.junit.jupiter.api.AfterEach
    void closeExecutionProcesses() {
        if (executions != null) executions.close();
    }
    private Instant now;
    private static final String TENANT = "deadline-tenant";
    private static final String SOURCE = "lake.raw.items";
    private static final String SNAPSHOT = "snapshot-1";
    private static final String STAGING = "s3://warehouse/staging/deadline";
    private static final Duration INITIAL_LEASE = Duration.ofMinutes(2);
    private static final DeferredAuthorizationScope SCOPE = DeferredAuthorizationScope.raw(
            new QualifiedTableName("lake", "raw", "items"), Set.of("embedding"),
            new QualifiedTableName("lake", "raw", "items"));
    private DataSource dataSource;
    private PostgresGenerationJobStore builds;
    private GenerationDispatchRequestFactory factory;

    @BeforeEach
    void setUp() throws Exception {
        initialize(SharedPostgresContainer.migratedDataSource("artifact_dispatch_deadline"));
    }

    private void initialize(DataSource source) {
        dataSource = source;
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "alice", SCOPE);
        now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        builds = ModelAuthorityFixtures.artifacts().builds(dataSource);
        executions = new org.pangrova.coordinator.testinfra.CoordinatorGenerationExecutionFixtures(dataSource);
        factory = new GenerationDispatchRequestFactory(
                ModelAuthorityFixtures.artifacts().stages(dataSource),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory(),
                new org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation(
                        ignored -> { throw new AssertionError("Index jobs have their existing pre-claim validator"); },
                        java.time.Clock.fixed(now, java.time.ZoneOffset.UTC), (job, candidates) -> {
                            throw new AssertionError("Index fixture has no retained receipt candidates");
                        }));
    }

    /** Same positive fixture against the caller's already migrated, isolated real PostgreSQL database. */
    static void verifyRenewalDeadline(DataSource source, long timeoutMillis) {
        var fixture = new GenerationDispatchDeadlineIntegrationTest();
        try {
            fixture.initialize(source);
            fixture.canonicalDeadlineCannotExceedInitialLeaseEvenAfterDatabaseRenewal(timeoutMillis);
        } finally {
            fixture.closeExecutionProcesses();
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {30_000, 600_000})
    void canonicalDeadlineCannotExceedInitialLeaseEvenAfterDatabaseRenewal(long timeoutMillis) {
        var lease = claim(timeoutMillis);
        var prepared = factory.prepare(lease, now);
        assertThat(prepared.evidence().lease()).isEqualTo(lease);
        assertThat(prepared.evidence().job().jobId()).isEqualTo(lease.jobId());
        var request = prepared.request().taskRequest();
        long expected = Math.min(lease.expiresAt().toEpochMilli(), now.toEpochMilli() + timeoutMillis);
        assertThat(request.getDeadlineEpochMs()).isEqualTo(expected);
        assertThat(request.getOperatorBindingsList()).allSatisfy(binding ->
                assertThat(binding.getExecutionPolicy().getDeadlineEpochMs()).isEqualTo(expected));
        assertThat(request.getSecurity().getPrincipal()).isEqualTo("alice");
        assertThat(request.getTraceContext().getTraceId()).matches("[0-9a-f]{32}")
                .isNotEqualTo("00000000000000000000000000000000");
        assertThat(request.getTraceContext().getSpanId()).matches("[0-9a-f]{16}")
                .isNotEqualTo("0000000000000000");
        assertThat(org.pangrova.protocol.catalog.CanonicalTaskRequests.callbackFor(request).getTraceContext())
                .isEqualTo(request.getTraceContext());
        assertThat(request.getAttempt().getFencingToken()).isEqualTo(lease.fencingToken());
        assertThat(request.getAttempt().getExecutionOwner().getOwnerId()).isEqualTo(lease.leaseOwner());
        assertThat(request.getAttempt().getQueryOrJobId()).isEqualTo(lease.executionAnchor().executionId());
        assertThat(request.getAttempt().getExecutionOwner().getOwnerIncarnation())
                .isEqualTo(lease.executionAnchor().ownerIncarnation());
        assertThat(request.getAttempt().getExecutionOwner().getFencingToken())
                .isEqualTo(lease.executionAnchor().fencingToken());
        var renewedAt = now.plusSeconds(10).plusNanos(123);
        var confirmedExpiry = builds.renewPage(lease, Duration.ofMinutes(10), renewedAt).orElseThrow();
        assertThat(confirmedExpiry).isEqualTo(now.plusSeconds(10).plus(Duration.ofMinutes(10)));
        var confirmedLease = lease.withConfirmedExpiry(confirmedExpiry);
        var preparedLease = ModelAuthorityFixtures.artifacts().stages(dataSource)
                .prepareLeasedPartition(confirmedLease, renewedAt, partition -> partition.lease());
        assertThat(preparedLease).isEqualTo(confirmedLease);
        var original = factory.prepare(lease, renewedAt);
        assertThat(original.evidence().lease()).isEqualTo(lease);
        var rebound = original.request().taskRequest();
        assertThat(rebound.getDeadlineEpochMs()).isLessThanOrEqualTo(lease.expiresAt().toEpochMilli());
        assertThat(request.getDeadlineEpochMs()).isEqualTo(expected);
        assertThatThrownBy(() -> factory.prepare(lease, lease.expiresAt()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("lease expired");
    }

    @Test
    void revocationBlocksNewDispatchAndRenewalOfTheRealFencedPage() throws Exception {
        var lease = claim(Duration.ofMinutes(10).toMillis());
        factory.prepare(lease, now);
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("DELETE FROM security_grants WHERE privilege='SELECT'");
        }
        assertThatThrownBy(() -> factory.prepare(lease, now.plusSeconds(1)))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> builds.renewPage(lease, INITIAL_LEASE, now.plusSeconds(1)))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void durableCancellationRetiresRetryResponsibilityWithoutRestoringRevokedPublication() throws Exception {
        var lease = claim(Duration.ofMinutes(10).toMillis());
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("DELETE FROM security_grants WHERE privilege='SELECT'");
        }
        assertThat(builds.cancelJob(TENANT, lease.jobId(), "real authorization revoked", now.plusSeconds(1))).isTrue();
        GenerationLeaseRetry.retry(builds, lease, now.plusSeconds(20), "Native exit observed", now.plusSeconds(2));
        assertThat(builds.findJob(TENANT, lease.jobId()).orElseThrow().state()).isEqualTo(GenerationJobState.CANCELLED);
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT state,lease_owner FROM artifact_build_pages WHERE tenant_id=? AND job_id=? AND page_id=?")) {
            statement.setString(1, TENANT);
            statement.setString(2, lease.jobId());
            statement.setString(3, lease.pageId());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString("state")).isEqualTo("CANCELLED");
                assertThat(rows.getString("lease_owner")).isNull();
            }
        }
    }

    @Test
    void liveRevokedJobCannotTurnAnExecutionExitIntoRequeuePermission() throws Exception {
        var lease = claim(Duration.ofMinutes(10).toMillis());
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("DELETE FROM security_grants WHERE privilege='SELECT'");
        }
        assertThatThrownBy(() -> GenerationLeaseRetry.retry(builds, lease, now.plusSeconds(20),
                "Native exit observed", now.plusSeconds(2))).isInstanceOf(AuthorizationDeniedException.class);
        assertThat(builds.findJob(TENANT, lease.jobId()).orElseThrow().state()).isEqualTo(GenerationJobState.RUNNING);
    }

    private GenerationLease claim(long timeoutMillis) {
        var plan = VectorGenerationPlanBuilder.build(List.of("lake", "raw", "items"), "embedding",
                BuiltInCapabilityCatalog.hnswArtifactBuildPlanRef(), BuiltInCapabilityCatalog.hnswArtifactFormat());
        var dependencies = GenerationDependencySet.sourceSnapshot(SOURCE, SNAPSHOT);
        var format = plan.format();
        var job = new GenerationJob(TENANT, "deadline-job", "deadline-index", GenerationOutputTypeIds.VECTOR_INDEX,
                "generation-1", SOURCE, SNAPSHOT, GenerationExecutionKind.BUILD, dependencies,
                GenerationEmptyPartitionPolicy.FORBID, STAGING, format.getFormatId(), format.getMajorVersion(),
                format.getMinorVersion(), HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()),
                format.getWriterBuildId(), "", "deadline-job", 1, 0, GenerationJobState.QUEUED,
                0, now, now, now);
        var pages = List.of(new GenerationPage(job.jobId(), "page-1", 0, 0, 0,
                GenerationPageKind.SOURCE_MAP, List.of(split()), List.of(), 3));
        var spec = GenerationDispatchSpecFactory.create(job.jobId(),
                org.pangrova.generation.submission.GenerationStageGraphFactory.forArtifactPages(plan.planBytes(), bindings(plan, dependencies), pages, java.util.List.of()),
                TENANT, "alice", SCOPE, new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, timeoutMillis));
        builds.createJob(job, spec, pages);
        return builds.claimNextPage(TENANT, job.jobId(), executions.takeOwnership(TENANT, job.jobId(), "coordinator-1", 1), 1, INITIAL_LEASE, now).orElseThrow();
    }

    private static byte[] bindings(GenerationPlan plan, GenerationDependencySet dependencies) {
        var output = ArtifactWriteBinding.newBuilder().setArtifactId("deadline-index")
                .setArtifactType(GenerationOutputTypeIds.VECTOR_INDEX).setGeneration("generation-1")
                .setSourceId(SOURCE).setSourceSnapshot(SNAPSHOT).setStagingUri(STAGING)
                .setFormat(plan.format()).setRowLocator(plan.rowLocator())
                .setExecutionKind(org.pangrova.protocol.v2.ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD)
                .setEmptyPartitionPolicy(org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                        .ARTIFACT_EMPTY_PARTITION_POLICY_FORBID)
                .addDependencies(ArtifactDependency.newBuilder().setKind("SOURCE_SNAPSHOT")
                        .setId(SOURCE).setVersion(SNAPSHOT))
                .setDependencySetChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(dependencies.sha256()))));
        return OperatorBindingSet.newBuilder().addBindings(OperatorBinding.newBuilder()
                .setPlanNodeId(plan.planNodeId()).setCapability(plan.capability()).setOutputArtifact(output))
                .build().toByteArray();
    }

    private static GenerationSplit split() {
        var split = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", SOURCE, SNAPSHOT, "object-1", "s3://warehouse/items.parquet", 0, 1024, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET).build()));
        return GenerationSplit.of(split.getDataObjectId(), split.toByteArray());
    }
}
