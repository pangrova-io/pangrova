package org.pangrova.coordinator.indexing.lifecycle;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DurableIndexBuildService;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.NativeIndexOutputFixture;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.LifecycleConfig;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.exception.NativeIndexCoverageInvalidException;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.INDEX;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.SNAPSHOT;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.NEXT_SNAPSHOT;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.TENANT;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.authority;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.buildCoordinator;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.descriptor;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.registry;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageLifecycleIntegrationTest.snapshotMetadata;

/** Real PostgreSQL evidence that a damaged proof does not prevent a fresh Native replacement. */
class NativeIndexCoverageRepairIntegrationTest extends ContainerTestBase {

    @TempDir
    Path temporaryDirectory;

    @Test
    void invalidNativeCoverageCanBeIsolatedThenRebuiltWithoutOldMappings() throws Exception {
        verifyInvalidNativeCoverage(SharedPostgresContainer.migratedDataSource("native_coverage_repair"), true);
    }

    @Test
    void invalidReadyNativeCoverageQueuesFreshReplacementButSqlFailureDoesNot() throws Exception {
        verifyInvalidNativeCoverage(SharedPostgresContainer.migratedDataSource("native_coverage_ready_repair"), false);
    }

    void verifyInvalidNativeCoverage(DataSource dataSource, boolean disableFirst) throws Exception {
        var builds = GenerationAuthorityFixtures.artifacts().builds(dataSource);
        var publications = GenerationAuthorityFixtures.artifacts().indexPublications(dataSource);
        var indexes = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        indexes.registerIndex(descriptor(IndexState.BUILDING));
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "native-builder", authority());
        var fixture = new NativeIndexCoverageLifecycleIntegrationTest();
        fixture.temporaryDirectory = temporaryDirectory;
        fixture.publishTwoPartitions(dataSource, builds, publications, indexes);
        var registry = registry(snapshotMetadata());
        var coordinator = buildCoordinator();
        var pinTokens = new java.util.ArrayList<org.pangrova.connector.api.index.SnapshotPinOwner>();
        var nativeBuilds = new DurableIndexBuildService(builds, indexes, registry, NativeIndexOutputFixture.ROOT,
                session -> new org.pangrova.connector.api.metadata.SnapshotPinProvider() {
                    @Override public void pinSnapshot(String catalog, String schema, String table,
                            String snapshot, org.pangrova.connector.api.index.SnapshotPinOwner owner) {
                        assertThat(session.getUser()).isEqualTo("native-builder");
                        assertThat(snapshot).isEqualTo(SNAPSHOT);
                        pinTokens.add(owner);
                    }
                    @Override public void unpinSnapshot(String catalog, String schema, String table,
                            String snapshot, org.pangrova.connector.api.index.SnapshotPinOwner owner) {
                        throw new AssertionError("Replacement must not release prior snapshot pins");
                    }
                    @Override public void validateSnapshotPin(String catalog, String schema, String table,
                            String snapshot, org.pangrova.connector.api.index.SnapshotPinOwner owner) {
                        assertThat(pinTokens).contains(owner);
                    }
                    @Override public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
                        return List.of(SNAPSHOT);
                    }
                    @Override public List<org.pangrova.connector.api.index.SnapshotPinReference> getSnapshotPinsForIndex(
                            String catalog, String schema, String table, String index) {
                        return List.of();
                    }
                }, NativeIndexOutputFixture::admit);
        try {
            var services = new IndexBuildServices(coordinator, nativeBuilds);
            var accessor = new ConnectorAccessorResolver(registry);
            IndexingConfig enabled = new IndexingConfig(temporaryDirectory.toString(), false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, true, 2), null));
            var ready = indexes.findIndex(INDEX).orElseThrow();
            var active = indexes.findActiveIndexGeneration(INDEX).orElseThrow();
            verifyOperationalSqlFailure(dataSource, indexes, services, accessor, enabled, ready, active, pinTokens);
            try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE index_generation_manifests SET manifest_sha256='"
                        + "c".repeat(64) + "' WHERE index_id='" + INDEX + "' AND generation=0");
            }
            var damaged = indexes.findActiveIndexGeneration(INDEX).orElseThrow();
            assertThatThrownBy(() -> indexes.getNativeIndexSourcePaths(ready, damaged))
                    .isInstanceOf(NativeIndexCoverageInvalidException.class);
            if (disableFirst) {
                IndexingConfig disabled = new IndexingConfig(temporaryDirectory.toString(), false, null,
                        new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, false, 2), null));
                checkAll(indexes, services, accessor, disabled, "coverage-repair-disabled");
                var stale = indexes.findIndex(INDEX).orElseThrow();
                assertThat(stale.state()).isEqualTo(IndexState.STALE);
                assertThat(stale.staleReason()).isEqualTo("native_publication_coverage_invalid");
                assertThat(stale.generation()).isZero();
                assertThat(indexes.findActiveIndexGeneration(INDEX)).contains(damaged);
                assertThat(pinTokens).isEmpty();
            }
            checkAll(indexes, services, accessor, enabled, "coverage-repair-enabled");
            var rebuilding = indexes.findIndex(INDEX).orElseThrow();
            // ONLINE_REPLACEMENT reserves a separate staging generation;
            // the damaged old descriptor stays isolated, not READY.
            assertThat(rebuilding.state()).isEqualTo(IndexState.STALE);
            assertThat(rebuilding.staleReason()).isEqualTo("native_publication_coverage_invalid");
            assertThat(rebuilding.generation()).isZero();
            assertThat(rebuilding.buildSnapshotId()).isEqualTo(SNAPSHOT);
            String attempt = indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, SNAPSHOT).orElseThrow();
            var owner = new org.pangrova.connector.api.index.SnapshotPinOwner(INDEX, 1, attempt);
            var pin = builds.findSnapshotPin(TENANT, owner.id()).orElseThrow();
            var queued = builds.findJob(TENANT, pin.jobId()).orElseThrow();
            assertThat(queued.state()).isEqualTo(GenerationJobState.QUEUED);
            assertThat(queued.expectedPages()).isEqualTo(2);
            assertThat(queued.sourceSnapshot()).isEqualTo(SNAPSHOT);
            assertThat(pin.authority().principal()).isEqualTo("native-builder");
            assertThat(pinTokens).containsExactly(owner);
            assertThat(indexes.findActiveIndexGeneration(INDEX)).contains(damaged);
            assertThat(builds.findPublishedGeneration(TENANT, INDEX, "0", SNAPSHOT)).isPresent();
        } finally {
            coordinator.close();
            registry.shutdown();
        }
    }

    static void verifyCommittedReplacement(
            IndexCommitHandler handler, IndexCommitHandler.MergedCommitFiles event,
            JdbcIndexMetadataStore indexes, PostgresGenerationJobStore builds,
            IndexGenerationManifest damaged) {
        handler.processTableCommit(event);
        var isolated = indexes.findIndex(INDEX).orElseThrow();
        assertThat(isolated.state()).isEqualTo(IndexState.STALE);
        assertThat(isolated.staleReason()).isEqualTo("native_publication_coverage_invalid");
        assertThat(isolated.generation()).isZero();
        String attempt = indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, NEXT_SNAPSHOT).orElseThrow();
        var owner = new org.pangrova.connector.api.index.SnapshotPinOwner(INDEX, 1, attempt);
        var pin = builds.findSnapshotPin(TENANT, owner.id()).orElseThrow();
        var queued = builds.findJob(TENANT, pin.jobId()).orElseThrow();
        assertThat(queued.sourceSnapshot()).isEqualTo(NEXT_SNAPSHOT);
        assertThat(queued.expectedPages()).isEqualTo(3);
        assertThat(indexes.findActiveIndexGeneration(INDEX)).contains(damaged);
        assertThat(builds.findPublishedGeneration(TENANT, INDEX, "0", SNAPSHOT)).isPresent();
    }

    private static void verifyOperationalSqlFailure(
            DataSource dataSource, JdbcIndexMetadataStore indexes,
            IndexBuildServices services, ConnectorAccessorResolver accessor, IndexingConfig enabled,
            IndexDescriptor ready, IndexGenerationManifest active, List<SnapshotPinOwner> pinTokens)
            throws Exception {
        // A genuinely unavailable SQL relation is an operational failure,
        // not proof that the prior generation has invalid coverage.
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("ALTER TABLE artifact_build_pages RENAME TO artifact_build_pages_unavailable");
            try {
                assertThatThrownBy(() -> indexes.getNativeIndexSourcePaths(ready, active))
                        .isInstanceOf(MetastoreException.class)
                        .isNotInstanceOf(NativeIndexCoverageInvalidException.class);
                checkAll(indexes, services, accessor, enabled, "coverage-sql-failure");
                assertThat(indexes.findIndex(INDEX)).contains(ready);
                assertThat(pinTokens).isEmpty();
            } finally {
                statement.executeUpdate("ALTER TABLE artifact_build_pages_unavailable RENAME TO artifact_build_pages");
            }
        }
    }

    private static void checkAll(JdbcIndexMetadataStore indexes, IndexBuildServices services,
            ConnectorAccessorResolver accessor, IndexingConfig config, String owner) {
        try (var checker = new IndexConsistencyChecker(new IndexConsistencyContext(indexes, services,
                accessor, config, new MaintenanceLeaderElection(new InMemoryDistributedLease(), owner)), null)) {
            checker.checkAll();
        }
    }
}
