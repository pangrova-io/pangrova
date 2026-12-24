package org.pangrova.testing.integration.control.ai;

import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.exception.CatalogExportStorageException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.ai.control.feature.CatalogExportBuildStore;
import org.pangrova.persistence.ai.postgresql.controlplane.DataCatalogStores;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.persistence.workflow.postgresql.generation.PostgresGenerationStores;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogExportTransactionIntegrationTest extends org.pangrova.testing.testkit.ContainerTestBase {
    private static final String TENANT = "export-tenant";
    private static final String PRINCIPAL = "exporter";
    private static final Instant NOW = Instant.parse("2026-10-01T00:00:00Z");
    private static final DeferredAuthorizationScope SCOPE = DeferredAuthorizationScope.raw(
            new QualifiedTableName("lake", "raw", "customers"), Set.of("id"),
            new QualifiedTableName("lake", "features", "customers"));
    private static final List<String> TABLES = List.of("artifact_build_jobs", "artifact_build_dispatch_specs",
            "artifact_build_pages", "artifact_execution_routes", "catalog_export_requests");
    private DataSource dataSource;
    private CatalogExportBuildStore store;
    private PostgresGenerationJobStore builds;

    @BeforeEach
    void setUp() throws Exception {
        initialize(MigratedPostgres.create());
    }

    void initialize(DataSource source) throws Exception {
        dataSource = source;
        GenerationAuthorityFixtures.provision(dataSource, TENANT, PRINCIPAL, SCOPE);
        builds = ModelAuthorityFixtures.artifacts().builds(dataSource);
        store = DataCatalogStores.jdbc(dataSource, builds).catalogExports();
    }

    @Test
    void commitsAndReplaysBothCatalogFamiliesWithTheSameDurableGraph() throws Exception {
        for (var kind : CatalogExportKind.values()) {
            var job = job(kind.name());
            var request = request(job, kind, PRINCIPAL);
            var spec = spec(job, TENANT, PRINCIPAL);
            store.createCatalogExportJob(request, job, spec, pages(job));
            store.createCatalogExportJob(request, job, spec, pages(job));
            assertThat(builds.findJob(TENANT, job.jobId())).contains(job);
            assertThat(builds.findDispatchSpec(TENANT, job.jobId())).contains(spec);
        }
        assertRows(2);
    }

    @Test
    void conflictingCatalogLinkRollsBackEveryNewBuildRow() throws Exception {
        var first = job("first");
        store.createCatalogExportJob(request(first, CatalogExportKind.FEATURE_VIEW, PRINCIPAL),
                first, spec(first, TENANT, PRINCIPAL), pages(first));
        var conflicting = job("second");
        assertThatThrownBy(() -> store.createCatalogExportJob(
                request(conflicting, CatalogExportKind.FEATURE_VIEW, PRINCIPAL),
                conflicting, spec(conflicting, TENANT, PRINCIPAL), pages(conflicting)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("another artifact job");
        assertThat(builds.findJob(TENANT, "first")).contains(first);
        assertThat(builds.findJob(TENANT, "second")).isEmpty();
        assertThat(builds.findDispatchSpec(TENANT, "second")).isEmpty();
        assertRows(1);
    }

    @Test
    void rejectsPrincipalTenantAndJobMismatchBeforeInsertion() throws Exception {
        var job = job("job");
        var request = request(job, CatalogExportKind.TRAINING_DATASET, PRINCIPAL);
        for (var invalid : List.of(spec(job, TENANT, "another-principal"),
                spec(job, "another-tenant", PRINCIPAL), spec(job("another-job"), TENANT, PRINCIPAL))) {
            assertThatThrownBy(() -> store.createCatalogExportJob(request, job, invalid, pages(job)))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity");
        }
        assertRows(0);
    }

    @Test
    void rejectsNonExportArtifactOrExecutionKindBeforeInsertion() throws Exception {
        for (var job : List.of(job("index", GenerationOutputTypeIds.VECTOR_INDEX, GenerationExecutionKind.EXPORT),
                job("build", GenerationOutputTypeIds.TABULAR_EXPORT, GenerationExecutionKind.BUILD))) {
            assertThatThrownBy(() -> store.createCatalogExportJob(
                    request(job, CatalogExportKind.FEATURE_VIEW, PRINCIPAL),
                    job, spec(job, TENANT, PRINCIPAL), pages(job)))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity");
        }
        assertRows(0);
    }

    @Test
    void revokedCurrentAuthorityCannotCreateTheCatalogLinkOrBuild() throws Exception {
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("DELETE FROM security_grants WHERE privilege='SELECT'");
        }
        var job = job("revoked");
        assertThatThrownBy(() -> store.createCatalogExportJob(
                request(job, CatalogExportKind.FEATURE_VIEW, PRINCIPAL),
                job, spec(job, TENANT, PRINCIPAL), pages(job)))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertRows(0);
    }

    @Test
    void injectedAuthoritySharesExportTransactionAndItsDenialRollsBackAllChanges() throws Exception {
        var calls = new AtomicInteger();
        var authority = new GenerationTransactionAuthority() {
            @Override
            public AuthorizedDispatch authorize(Connection connection, String tenant, String job) {
                throw new AssertionError("Creation validates the supplied specification before persistence");
            }

            @Override
            public void requireCurrent(Connection connection, GenerationDispatchSpec spec) throws SQLException {
                assertThat(connection.getAutoCommit()).isFalse();
                calls.incrementAndGet();
                try (var statement = connection.prepareStatement(
                        "UPDATE tenants SET status='DELETED' WHERE tenant_id=?")) {
                    statement.setString(1, TENANT);
                    assertThat(statement.executeUpdate()).isEqualTo(1);
                }
                ModelAuthorityFixtures.artifacts().authority().requireCurrent(connection, spec);
            }

            @Override
            public void requireCurrent(Connection connection, String tenant, String principal,
                    DeferredAuthorizationScope authorizationScope) {
                throw new AssertionError("Catalog export creation validates the supplied specification");
            }
        };
        var guardedBuilds = new PostgresGenerationJobStore(dataSource, authority, PostgresGenerationStores.executionFence(),
                PostgresGenerationStores.publicationCandidates());
        var guarded = DataCatalogStores.jdbc(dataSource, guardedBuilds).catalogExports();
        var job = job("authority-transaction");
        var request = request(job, CatalogExportKind.FEATURE_VIEW, PRINCIPAL);
        var spec = spec(job, TENANT, PRINCIPAL);
        assertThatThrownBy(() -> guarded.createCatalogExportJob(request, job, spec, pages(job)))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThat(calls).hasValue(1);
        assertRows(0);

        // The export owner rolled back the authority transaction as well as all build/link writes.
        store.createCatalogExportJob(request, job, spec, pages(job));
        assertRows(1);
    }

    @Test
    void sqlFailurePreservesClientCodeAndRollsBackTheBuildBeforeTheCatalogLink() throws Exception {
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE catalog_export_requests ADD CONSTRAINT reject_export CHECK (false)");
        }
        var job = job("sql-failure");
        var request = request(job, CatalogExportKind.FEATURE_VIEW, PRINCIPAL);
        var spec = spec(job, TENANT, PRINCIPAL);
        assertThatThrownBy(() -> store.createCatalogExportJob(request, job, spec, pages(job)))
                .isInstanceOfSatisfying(CatalogExportStorageException.class, failure -> {
                    assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.METADATA_METASTORE_ERROR);
                    assertThat(failure.getCause()).isInstanceOf(SQLException.class);
                    assertThat(((SQLException) failure.getCause()).getSQLState()).isEqualTo("23514");
                });
        assertRows(0);
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE catalog_export_requests DROP CONSTRAINT reject_export");
        }
        store.createCatalogExportJob(request, job, spec, pages(job));
        assertRows(1);
    }

    @Test
    void expiredExecutionCannotCompleteAfterWaitingForTheOriginalJob() throws Exception {
        verifyCompletionWait(false, false);
    }

    @Test
    void expiredExecutionRollsBackOutputsAfterWaitingForOriginalCustody() throws Exception {
        verifyCompletionWait(true, false);
    }

    @Test
    void expiredPageLeaseCannotCompleteWhileItsExecutionRemainsLive() throws Exception {
        verifyCompletionWait(false, true);
    }

    @Test
    void expiredPageLeaseAfterCustodyWaitAlsoRollsBackOutputs() throws Exception {
        verifyCompletionWait(true, true);
    }

    private void verifyCompletionWait(boolean custody, boolean pageOnly) throws Exception {
        var job = job(custody ? "custody-fence" : "job-fence");
        builds.createJob(job, spec(job, TENANT, PRINCIPAL), pages(job));
        var execution = new org.pangrova.generation.api.identity.GenerationJobKey(TENANT, job.jobId()).executionId();
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(dataSource);
        var original = anchors.tryAcquire(execution, "owner-a", "incarnation-a",
                java.time.Duration.ofSeconds(pageOnly ? 40 : 5)).orElseThrow();
        var lease = builds.claimNextPage(TENANT, job.jobId(), original, 1,
                java.time.Duration.ofSeconds(5), original.acquiredAt()).orElseThrow();
        String key = "staging/_pangrova/blob-extents/" + "a".repeat(64) + "/" + "b".repeat(64) + ".bin";
        String uri = custody ? "s3://exports/" + key : job.stagingUri() + "/output.arrow";
        var completion = completion(lease, uri, databaseNow());
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            if (custody) {
                org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.lockExtentPackPaths(blocker,
                        List.of(new org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence
                                .PackRegistration("S3", key, "version-a")), true);
            } else {
                try (var sql = blocker.prepareStatement(
                        "SELECT job_id FROM artifact_build_jobs WHERE tenant_id=? AND job_id=? FOR UPDATE")) {
                    sql.setString(1, TENANT);
                    sql.setString(2, job.jobId());
                    sql.execute();
                }
            }
            int pid = backendPid(blocker);
            var pending = executor.submit(() -> builds.completePage(completion));
            awaitBlockedBy(pid);
            awaitExpired(pageOnly ? lease.expiresAt() : original.expiresAt());
            if (pageOnly) assertThat(Instant.now()).isBefore(original.expiresAt());
            blocker.commit();
            if (custody) {
                var loss = assertThatThrownBy(() -> pending.get(10, java.util.concurrent.TimeUnit.SECONDS))
                        .isInstanceOf(java.util.concurrent.ExecutionException.class);
                if (pageOnly) {
                    loss.hasCauseInstanceOf(IllegalStateException.class)
                            .hasRootCauseMessage("artifact completion page lease expired");
                } else {
                    loss.hasCauseInstanceOf(
                            org.pangrova.generation.api.exception.GenerationExecutionOwnerLostException.class);
                }
            } else {
                assertThat(pending.get(10, java.util.concurrent.TimeUnit.SECONDS)).isFalse();
            }
            assertCompletionState(job.jobId(), "LEASED", 0, 0);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        }

        // The same expired owner cannot publish later. A fresh original owner can claim
        // the now-expired page, complete once, and replay the exact confirmed report.
        assertThat(builds.completePage(completion)).isFalse();
        var next = pageOnly ? original : anchors.tryAcquire(execution, "owner-b", "incarnation-b",
                java.time.Duration.ofSeconds(30)).orElseThrow();
        var newLease = builds.claimNextPage(TENANT, job.jobId(), next, 2,
                java.time.Duration.ofSeconds(30), databaseNow()).orElseThrow();
        var replacement = completion(newLease, uri, databaseNow());
        assertThat(builds.completePage(replacement)).isTrue();
        assertThat(builds.completePage(replacement)).isTrue();
        assertCompletionState(job.jobId(), "SUCCEEDED", 1, 1);
    }

    private static org.pangrova.generation.api.page.GenerationPageCompletion completion(
            org.pangrova.generation.api.page.GenerationLease lease, String uri, Instant completedAt) {
        byte[] report = {1, 2, 3};
        var output = new org.pangrova.generation.api.output.GenerationOutput("output", uri, "TABULAR_DATA",
                lease.pageId(), 0, org.pangrova.generation.api.enums.GenerationOutputScope.WORK_UNIT,
                10, 1, "c".repeat(64), "", "version-a");
        return new org.pangrova.generation.api.page.GenerationPageCompletion(lease.tenantId(), lease.jobId(),
                lease.pageId(), lease.fencingToken(), lease.ownerEpoch(), report,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(report), List.of(output),
                completedAt, org.pangrova.generation.api.execution.GenerationExecutionOwner
                        .from(lease.executionAnchor()));
    }

    private static int backendPid(Connection connection) throws SQLException {
        try (var statement = connection.createStatement();
             var row = statement.executeQuery("SELECT pg_backend_pid()")) {
            row.next();
            return row.getInt(1);
        }
    }

    private void awaitBlockedBy(int blocker) {
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(4)).until(() -> {
            try (var connection = dataSource.getConnection(); var sql = connection.prepareStatement(
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE ?=ANY(pg_blocking_pids(pid)))")) {
                sql.setInt(1, blocker);
                try (var row = sql.executeQuery()) {
                    row.next();
                    return row.getBoolean(1);
                }
            }
        });
    }

    private Instant databaseNow() throws SQLException {
        try (var connection = dataSource.getConnection(); var sql = connection.createStatement();
             var row = sql.executeQuery("SELECT clock_timestamp()")) {
            row.next();
            return row.getTimestamp(1).toInstant();
        }
    }

    private void awaitExpired(Instant expiresAt) {
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(8)).until(() -> {
            try (var connection = dataSource.getConnection(); var sql = connection.prepareStatement(
                    "SELECT clock_timestamp()>=?")) {
                sql.setObject(1, expiresAt.atOffset(java.time.ZoneOffset.UTC));
                try (var row = sql.executeQuery()) {
                    row.next();
                    return row.getBoolean(1);
                }
            }
        });
    }

    private void assertCompletionState(String job, String page, int completed, int outputs) throws SQLException {
        try (var connection = dataSource.getConnection(); var sql = connection.prepareStatement("""
                SELECT p.state, j.completed_pages, j.state, (SELECT COUNT(*) FROM artifact_build_outputs o
                    WHERE o.tenant_id=j.tenant_id AND o.job_id=j.job_id)
                FROM artifact_build_jobs j JOIN artifact_build_pages p USING(tenant_id,job_id)
                WHERE j.tenant_id=? AND j.job_id=?
                """)) {
            sql.setString(1, TENANT);
            sql.setString(2, job);
            try (var row = sql.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString(1)).isEqualTo(page);
                assertThat(row.getInt(2)).isEqualTo(completed);
                assertThat(row.getString(3)).isEqualTo(completed == 0 ? "RUNNING" : "READY_TO_PUBLISH");
                assertThat(row.getLong(4)).isEqualTo(outputs);
                assertThat(row.next()).isFalse();
            }
        }
    }

    private void assertRows(int expected) throws Exception {
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            for (String table : TABLES) {
                try (var result = statement.executeQuery("SELECT count(*) FROM " + table)) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(1)).as(table).isEqualTo(expected);
                }
            }
        }
    }

    private static CatalogExportRequest request(GenerationJob job,
            CatalogExportKind kind, String principal) {
        return new CatalogExportRequest(TENANT, kind, "lake", "features", "customers", 1,
                job.stagingGeneration(), job.artifactId(), job.jobId(), job.dependencySet().sha256(), principal, NOW);
    }

    private static GenerationJob job(String id) {
        return job(id, GenerationOutputTypeIds.TABULAR_EXPORT, GenerationExecutionKind.EXPORT);
    }

    private static GenerationJob job(String id, String artifactType, GenerationExecutionKind executionKind) {
        return new GenerationJob(TENANT, id, "export-" + id, artifactType, "generation-1",
                "lake.raw.customers", "snapshot-1", executionKind,
                GenerationDependencySet.sourceSnapshot("lake.raw.customers", "snapshot-1"),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "s3://exports/" + id,
                "pangrova.tabular-export.arrow-stream", 1, 0, "a".repeat(64), "writer", "", id,
                1, 0, GenerationJobState.QUEUED, 0, NOW, NOW, NOW);
    }

    private static List<GenerationPage> pages(GenerationJob job) {
        return List.of(new GenerationPage(job.jobId(), "page", 0, 0, 0,
                GenerationPageKind.RELATIONAL_PARTITION, List.of(), List.of(), 3));
    }

    private static GenerationDispatchSpec spec(GenerationJob job, String tenant, String principal) {
        var stage = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.RELATIONAL_PARTITION,
                new byte[]{1}, GenerationStageTemplate.of(new byte[]{2}, List.of(), List.of()),
                List.of(), List.of(), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, GenerationGraphPurpose.RELATIONAL_EXPORT,
                List.of(stage), List.of(), List.of());
        return new GenerationDispatchSpec(job.jobId(), graph, tenant, principal, SCOPE, 4096, 1, 4096, 60_000);
    }
}
