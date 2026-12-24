package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.metadata.testinfra.VersionedIndexReportFixture;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DurableIndexBuildService;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.NativeIndexOutputFixture;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.generation.submission.GenerationStageGraphFactory;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.LifecycleConfig;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.indexing.strategy.IndexEngineRegistry;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.GenerationExecutionFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.persistence.generation.postgresql.publication.JdbcIndexGenerationPublicationStore;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.persistence.indexing.api.exception.NativeIndexCoverageInvalidException;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotFileDelta;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageRetrievalFixture.resolvePublishedVector;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageRetrievalFixture.fixtureDependencies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageRetainedFixture.originalFixturePin;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageRetainedFixture.priorPinVerifier;
import static org.pangrova.coordinator.indexing.lifecycle.NativeIndexCoverageRetainedFixture.bindOriginalFixtureJob;

/** Real publication and connector evidence for Native index maintenance coverage. */
class NativeIndexCoverageLifecycleIntegrationTest extends ContainerTestBase {

    // Historical index descriptor timestamp remains the original expected publication CAS.
    private static final Instant START = Instant.parse("2026-10-01T00:00:00Z");
    private Instant buildStart;
    static final String TENANT = "native-coverage-tenant";
    static final String INDEX = "native-coverage-index";
    private static final String JOB = "index-build:tenant-"
            + Sha256Digests.sha256Hex(TENANT).substring(0, 32) + ":" + INDEX + ":generation:0";
    static final String SNAPSHOT = "41";
    static final String NEXT_SNAPSHOT = "42";
    static final QualifiedTableName TABLE = new QualifiedTableName("catalog", "schema", "items");

    @TempDir
    Path temporaryDirectory;

    @Test
    void sameSnapshotNativeGenerationWithEmptyPartitionRemainsReadyAcrossCycles() throws Exception {
        verifyQualifiedDiskAnnCoverage(SharedPostgresContainer.migratedDataSource("native_coverage_lifecycle"));
    }

    @Test
    void historicalSnapshotOnlyPublicationIsNotSelectedSourceProof() throws Exception {
        var dataSource = SharedPostgresContainer.migratedDataSource("native_retrieval_snapshot_only");
        var builds = GenerationAuthorityFixtures.artifacts().builds(dataSource);
        var publications = GenerationAuthorityFixtures.artifacts().indexPublications(dataSource);
        var indexes = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        indexes.registerIndex(descriptor(IndexState.BUILDING));
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "native-builder", authority());
        publishTwoPartitions(dataSource, builds, publications, indexes, BuiltInCapabilityCatalog.diskAnnArtifactFormat(),
                GenerationDependencySet.sourceSnapshot(TABLE.toString(), SNAPSHOT), false);
        assertThat(resolvePublishedVector(builds, false)).isEmpty();
        assertThat(resolvePublishedVector(builds, true)).isEmpty();
        assertThat(indexes.findIndex(INDEX).orElseThrow().state()).isEqualTo(IndexState.READY);
        NativeIndexMaintenanceSourceIntegrationTest.assertUnqualifiedHistoricalPublication(
                indexes, builds, temporaryDirectory);
    }

    void verifyQualifiedDiskAnnCoverage(DataSource dataSource) throws Exception {
        PostgresGenerationJobStore builds = GenerationAuthorityFixtures.artifacts().builds(dataSource);
        JdbcIndexGenerationPublicationStore publications =
                GenerationAuthorityFixtures.artifacts().indexPublications(dataSource);
        JdbcIndexMetadataStore indexes = new JdbcIndexMetadataStore(
                dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        IndexDescriptor descriptor = descriptor(IndexState.BUILDING);
        indexes.registerIndex(descriptor);
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "native-builder", authority());
        publishTwoPartitions(dataSource, builds, publications, indexes);
        NativeIndexPublicationCandidateAssertions.verify(indexes, descriptor, TABLE, START, SNAPSHOT);
        assertThat(resolvePublishedVector(builds, false)).containsKey("VECTOR:embedding");
        assertThat(resolvePublishedVector(builds, true)).containsKey("VECTOR:embedding");
        assertThat(resolvePublishedVector(builds, false, 64, "DISK_ANN", "other-selected-source")).isEmpty();
        // The same actual published generation is optional when its task-wide work
        // is not admissible. Two immutable source objects at 50k each exactly fit.
        assertThat(resolvePublishedVector(builds, true, 50_000)).containsKey("VECTOR:embedding");
        assertThat(resolvePublishedVector(builds, true, 50_001)).isEmpty();
        assertThat(resolvePublishedVector(builds, true, Long.MAX_VALUE)).isEmpty();
        assertThat(resolvePublishedVector(builds, false, 9)).isEmpty();
        assertThat(resolvePublishedVector(builds, false, 10)).containsKey("VECTOR:embedding");

        CatalogRegistry registry = registry(snapshotMetadata());
        IndexBuildCoordinator coordinator = buildCoordinator();
        IndexConsistencyChecker checker = null;
        try {
            var nativeBuilds = new DurableIndexBuildService(builds, indexes, registry, NativeIndexOutputFixture.ROOT,
                    session -> new org.pangrova.connector.api.metadata.SnapshotPinProvider() {
                        @Override public void pinSnapshot(String catalog, String schema, String table,
                                String snapshot, org.pangrova.connector.api.index.SnapshotPinOwner owner) {}
                        @Override public void unpinSnapshot(String catalog, String schema, String table,
                                String snapshot, org.pangrova.connector.api.index.SnapshotPinOwner owner) {}
                        @Override public void validateSnapshotPin(String catalog, String schema, String table,
                                String snapshot, org.pangrova.connector.api.index.SnapshotPinOwner owner) {}
                        @Override public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
                            return List.of();
                        }
                        @Override public List<org.pangrova.connector.api.index.SnapshotPinReference>
                                getSnapshotPinsForIndex(String catalog, String schema, String table, String index) {
                            return List.of();
                        }
                    }, NativeIndexOutputFixture::admit);
            var config = new IndexingConfig(temporaryDirectory.toString(), false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, true, 2), null));
            var context = new IndexConsistencyContext(
                    indexes, new IndexBuildServices(coordinator, nativeBuilds),
                    new ConnectorAccessorResolver(registry), config,
                    new MaintenanceLeaderElection(new InMemoryDistributedLease(), "native-coverage-test"));
            checker = new IndexConsistencyChecker(context, null);

            for (int cycle = 0; cycle < 3; cycle++) {
                checker.checkAll();
                assertThat(indexes.findIndex(INDEX).orElseThrow())
                        .as("same-snapshot READY Native generation must not be replaced in cycle %s", cycle)
                        .satisfies(current -> {
                            assertThat(current.state()).isEqualTo(IndexState.READY);
                            assertThat(current.generation()).isZero();
                        });
            }
        } finally {
            if (checker != null) {
                checker.close();
            }
            coordinator.close();
            registry.shutdown();
        }
    }

    @Test
    void legacyDiskAnnWriterUsesExactFallbackAndKeepsPriorPublicationDuringAuthorizedReplacement() throws Exception {
        verifyLegacyDiskAnnUpgrade(SharedPostgresContainer.migratedDataSource("native_diskann_upgrade"));
    }

    void verifyLegacyDiskAnnUpgrade(DataSource dataSource) throws Exception {
        verifyLegacyGraphUpgrade(dataSource, "DISK_ANN");
    }

    @Test
    void legacyHnswWriterUsesExactFallbackAndKeepsPriorPublicationDuringAuthorizedReplacement() throws Exception {
        verifyLegacyGraphUpgrade(SharedPostgresContainer.migratedDataSource("native_hnsw_upgrade"), "HNSW");
    }

    void verifyLegacyGraphUpgrade(DataSource dataSource, String algorithm) throws Exception {
        var builds = GenerationAuthorityFixtures.artifacts().builds(dataSource);
        var publications = GenerationAuthorityFixtures.artifacts().indexPublications(dataSource);
        var indexes = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        indexes.registerIndex(descriptor(IndexState.BUILDING, algorithm));
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "native-builder", authority());
        var qualified = BuiltInCapabilityCatalog.vectorArtifactFormat(algorithm);
        publishTwoPartitions(dataSource, builds, publications, indexes, qualified.toBuilder()
                .setWriterBuildId(BuiltInCapabilityIdentifiers.NATIVE_BUILD_ID).build());
        assertThat(resolvePublishedVector(builds, false, 64, algorithm)).isEmpty();
        if (algorithm.equals("DISK_ANN")) {
            assertThat(resolvePublishedVector(builds, true)).isEmpty();
        } else {
            assertThat(resolvePublishedVector(builds, false, 64, "DISK_ANN")).isEmpty();
        }
        var prior = indexes.findActiveIndexGeneration(INDEX).orElseThrow();
        var registry = registry(snapshotMetadata());
        var coordinator = buildCoordinator();
        var pinTokens = new java.util.ArrayList<org.pangrova.connector.api.index.SnapshotPinOwner>();
        var nativeBuilds = new DurableIndexBuildService(builds, indexes, registry, NativeIndexOutputFixture.ROOT,
                session -> new org.pangrova.connector.api.metadata.SnapshotPinProvider() {
                    @Override public void pinSnapshot(String catalog, String schema, String table, String snapshot,
                            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
                        assertThat(session.getUser()).isEqualTo("native-builder");
                        assertThat(snapshot).isEqualTo(SNAPSHOT);
                        pinTokens.add(owner);
                    }
                    @Override public void unpinSnapshot(String catalog, String schema, String table, String snapshot,
                            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
                        throw new AssertionError("Upgrade must not release prior pins");
                    }
                    @Override public void validateSnapshotPin(String catalog, String schema, String table, String snapshot,
                            org.pangrova.connector.api.index.SnapshotPinOwner owner) {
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
            try (var handler = new IndexCommitHandler(new IndexCommitContext(indexes, services, accessor), null, 8)) {
                var event = new IndexCommitHandler.MergedCommitFiles(TENANT, TABLE.catalog(), TABLE.schema(),
                        TABLE.table(), List.of(), List.of(),
                        org.pangrova.connector.api.enums.CommitEventType.APPEND, SNAPSHOT, null);
                var replacement = handler.resolveRefreshInput(indexes, snapshotMetadata(),
                        indexes.findIndex(INDEX).orElseThrow(), event);
                assertThat(replacement.forceReplacement()).isTrue();
                assertThat(replacement.addedFiles()).extracting(file -> file.filePath())
                        .containsExactly("data-object-1", "data-object-2");
            }
            IndexingConfig disabled = new IndexingConfig(temporaryDirectory.toString(), false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, false, 2), null));
            try (var checker = new IndexConsistencyChecker(new IndexConsistencyContext(indexes, services, accessor,
                    disabled, new MaintenanceLeaderElection(new InMemoryDistributedLease(), algorithm + "-disabled")), null)) {
                checker.checkAll();
                assertThat(indexes.findIndex(INDEX).orElseThrow().state()).isEqualTo(IndexState.STALE);
                assertThat(indexes.findIndex(INDEX).orElseThrow().staleReason())
                        .isEqualTo(algorithm.equals("HNSW") ? "hnsw_strong_level_zero_provenance_required"
                                : "diskann_reachability_provenance_required");
                assertThat(indexes.findActiveIndexGeneration(INDEX)).contains(prior);
                assertThat(pinTokens).isEmpty();
            }
            IndexingConfig enabled = new IndexingConfig(temporaryDirectory.toString(), false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, true, 2), null));
            try (var checker = new IndexConsistencyChecker(new IndexConsistencyContext(indexes, services, accessor,
                    enabled, new MaintenanceLeaderElection(new InMemoryDistributedLease(), algorithm + "-enabled")), null)) {
                checker.checkAll();
                String attempt = indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, SNAPSHOT).orElseThrow();
                var owner = new org.pangrova.connector.api.index.SnapshotPinOwner(INDEX, 1, attempt);
                var pin = builds.findSnapshotPin(TENANT, owner.id()).orElseThrow();
                var queued = builds.findJob(TENANT, pin.jobId()).orElseThrow();
                assertThat(queued.state()).isEqualTo(GenerationJobState.QUEUED);
                assertThat(queued.expectedPages()).isEqualTo(2);
                assertThat(queued.writerBuildId()).isEqualTo(qualified.getWriterBuildId());
                assertThat(pin.authority().principal()).isEqualTo("native-builder");
                assertThat(pinTokens).containsExactly(owner);
                assertThat(indexes.findActiveIndexGeneration(INDEX)).contains(prior);
                assertThat(builds.findPublishedGeneration(TENANT, INDEX, "0", SNAPSHOT)).isPresent();
                // Queueing does not bless any staged artifacts as an active generation.
                assertThat(resolvePublishedVector(builds, false, 64, algorithm)).isEmpty();
            }
        } finally {
            coordinator.close();
            registry.shutdown();
        }
    }

    @Test
    void qualifiedHnswPublicationOnlyResolvesItsExactGraphContract() throws Exception {
        verifyQualifiedHnswPublication(SharedPostgresContainer.migratedDataSource("native_hnsw_qualified"));
    }

    void verifyQualifiedHnswPublication(DataSource dataSource) {
        var builds = GenerationAuthorityFixtures.artifacts().builds(dataSource);
        var publications = GenerationAuthorityFixtures.artifacts().indexPublications(dataSource);
        var indexes = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        indexes.registerIndex(descriptor(IndexState.BUILDING, "HNSW"));
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "native-builder", authority());
        publishTwoPartitions(dataSource, builds, publications, indexes, BuiltInCapabilityCatalog.hnswArtifactFormat());
        var active = indexes.findActiveIndexGeneration(INDEX).orElseThrow();
        assertThat(IndexGenerationAdmission.incompatibility(indexes.findIndex(INDEX).orElseThrow(), active)).isEmpty();
        assertThat(resolvePublishedVector(builds, false, 64, "HNSW")).containsKey("VECTOR:embedding");
        assertThat(resolvePublishedVector(builds, false, 9, "HNSW")).isEmpty();
        assertThat(resolvePublishedVector(builds, false, 64, "DISK_ANN")).isEmpty();
        assertThat(resolvePublishedVector(builds, true)).isEmpty();
    }

    @Test
    void disabledAutoRebuildRetiresDriftedNativeGenerationButAllowsExplicitReservation() throws Exception {
        verifyDriftRetirement(SharedPostgresContainer.migratedDataSource("native_coverage_retirement"));
    }

    private void verifyDriftRetirement(DataSource dataSource) throws Exception {
        PostgresGenerationJobStore builds = GenerationAuthorityFixtures.artifacts().builds(dataSource);
        JdbcIndexGenerationPublicationStore publications =
                GenerationAuthorityFixtures.artifacts().indexPublications(dataSource);
        JdbcIndexMetadataStore indexes = new JdbcIndexMetadataStore(
                dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        indexes.registerIndex(descriptor(IndexState.BUILDING));
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "native-builder", authority());
        publishTwoPartitions(dataSource, builds, publications, indexes, BuiltInCapabilityCatalog.diskAnnArtifactFormat(),
                fixtureDependencies(), true);
        var ready = indexes.findIndex(INDEX).orElseThrow();
        var active = indexes.findActiveIndexGeneration(INDEX).orElseThrow();
        assertThat(indexes.retireNativeGenerationForSourceDrift(
                ready, active, SNAPSHOT, buildStart.plusSeconds(12))).isFalse();

        CatalogRegistry registry = registry(forwardSnapshotMetadata());
        IndexBuildCoordinator coordinator = buildCoordinator();
        var nativeBuilds = new DurableIndexBuildService(
                builds, indexes, registry, NativeIndexOutputFixture.ROOT, session -> priorPinVerifier(), NativeIndexOutputFixture::admit);
        var config = new IndexingConfig(temporaryDirectory.toString(), false, null,
                new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, false, 2), null));
        try (var checker = new IndexConsistencyChecker(new IndexConsistencyContext(
                indexes, new IndexBuildServices(coordinator, nativeBuilds),
                new ConnectorAccessorResolver(registry), config,
                new MaintenanceLeaderElection(new InMemoryDistributedLease(), "native-retirement-test")), null)) {
            checker.checkAll();
            var stale = indexes.findIndex(INDEX).orElseThrow();
            assertThat(stale.state()).isEqualTo(IndexState.STALE);
            assertThat(stale.staleReason()).isEqualTo("native_source_snapshot_changed");
            assertThat(stale.generation()).isZero();
            assertThat(indexes.findActiveIndexGeneration(INDEX)).isEmpty();
            try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                    "SELECT retired_at,retirement_reason FROM index_generation_manifests "
                            + "WHERE index_id=? AND generation=0")) {
                statement.setString(1, INDEX);
                try (var row = statement.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getTimestamp("retired_at").toInstant()).isEqualTo(stale.updatedAt());
                    assertThat(row.getString("retirement_reason")).isEqualTo("source_snapshot_drift");
                }
            }
            assertThat(builds.findPublishedGeneration(TENANT, INDEX, "0", SNAPSHOT)).isPresent();
            assertThat(indexes.retireNativeGenerationForSourceDrift(
                    ready, active, NEXT_SNAPSHOT, Instant.now())).isFalse();

            assertThat(indexes.beginIndexGeneration(INDEX, 1, NEXT_SNAPSHOT, Instant.now(),
                    stale.updatedAt(), stale.state(), stale.generation(), stale.sourceSchemaFingerprint())).isTrue();
        } finally {
            coordinator.close();
            registry.shutdown();
        }
    }

    @Test
    void forwardCommitUsesNativeSourceCoverageAndInvalidProofRequiresFreshReplacement() throws Exception {
        verifyForwardCommit(SharedPostgresContainer.migratedDataSource("native_coverage_commit"));
    }

    void verifyForwardCommit(DataSource dataSource) throws Exception {
        PostgresGenerationJobStore builds = GenerationAuthorityFixtures.artifacts().builds(dataSource);
        JdbcIndexGenerationPublicationStore publications =
                GenerationAuthorityFixtures.artifacts().indexPublications(dataSource);
        JdbcIndexMetadataStore indexes = new JdbcIndexMetadataStore(
                dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        IndexDescriptor descriptor = descriptor(IndexState.BUILDING);
        indexes.registerIndex(descriptor);
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "native-builder", authority());
        publishTwoPartitions(dataSource, builds, publications, indexes, BuiltInCapabilityCatalog.diskAnnArtifactFormat(),
                fixtureDependencies(), true);

        CatalogRegistry registry = registry(forwardSnapshotMetadata());
        IndexBuildCoordinator coordinator = buildCoordinator();
        var nativeBuilds = new DurableIndexBuildService(builds, indexes, registry, NativeIndexOutputFixture.ROOT,
                session -> new org.pangrova.connector.api.metadata.SnapshotPinProvider() {
                    @Override public void pinSnapshot(String catalog, String schema, String table,
                            String snapshot, org.pangrova.connector.api.index.SnapshotPinOwner owner) {}
                    @Override public void unpinSnapshot(String catalog, String schema, String table,
                            String snapshot, org.pangrova.connector.api.index.SnapshotPinOwner owner) {}
                    @Override public void validateSnapshotPin(String catalog, String schema, String table,
                            String snapshot, org.pangrova.connector.api.index.SnapshotPinOwner owner) {
                        if (owner.generation() == 0) {
                            assertThat(owner).isEqualTo(originalFixturePin());
                            assertThat(snapshot).isEqualTo(SNAPSHOT);
                        } else {
                            assertThat(snapshot).isEqualTo(NEXT_SNAPSHOT);
                        }
                    }
                    @Override public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
                        return List.of();
                    }
                    @Override public List<org.pangrova.connector.api.index.SnapshotPinReference>
                            getSnapshotPinsForIndex(String catalog, String schema, String table, String index) {
                        return List.of();
                    }
                }, NativeIndexOutputFixture::admit);
        var context = new IndexCommitContext(
                indexes, new IndexBuildServices(coordinator, nativeBuilds),
                new ConnectorAccessorResolver(registry));
        IndexCommitHandler handler = new IndexCommitHandler(context, null, 8);
        try {
            var event = new IndexCommitHandler.MergedCommitFiles(
                    TENANT, TABLE.catalog(), TABLE.schema(), TABLE.table(),
                    List.of("data-object-3"), List.of(),
                    org.pangrova.connector.api.enums.CommitEventType.APPEND, NEXT_SNAPSHOT, null);

            IndexRefreshInput delta = handler.resolveRefreshInput(
                    indexes, forwardSnapshotMetadata(), indexes.findIndex(INDEX).orElseThrow(), event);
            assertThat(delta.sourceSnapshot()).isEqualTo(NEXT_SNAPSHOT);
            assertThat(delta.addedFiles()).extracting(file -> file.filePath())
                    .containsExactly("data-object-3");
            assertThat(delta.removedFiles()).isEmpty();
            assertThat(delta.forceReplacement()).isFalse();

            IndexRefreshInput replacement = handler.resolveRefreshInput(
                    indexes, forwardSnapshotMetadata(true), indexes.findIndex(INDEX).orElseThrow(), event);
            assertThat(replacement.addedFiles()).extracting(file -> file.filePath())
                    .containsExactly("data-object-1", "data-object-2", "data-object-3", "unexpected-object");
            assertThat(replacement.removedFiles()).containsExactlyInAnyOrder("data-object-1", "data-object-2");
            assertThat(replacement.forceReplacement()).isTrue();

            try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
                statement.executeUpdate("UPDATE index_generation_manifests SET manifest_sha256='"
                        + "c".repeat(64) + "' WHERE index_id='" + INDEX + "' AND generation=0");
            }
            var ready = indexes.findIndex(INDEX).orElseThrow();
            var damaged = indexes.findActiveIndexGeneration(INDEX).orElseThrow();
            assertThatThrownBy(() -> indexes.getNativeIndexSourcePaths(ready, damaged))
                    .isInstanceOf(NativeIndexCoverageInvalidException.class)
                    .hasMessageContaining("differs from its durable publication");
            IndexRefreshInput repaired = handler.resolveRefreshInput(
                    indexes, forwardSnapshotMetadata(), ready, event);
            assertThat(repaired.sourceSnapshot()).isEqualTo(NEXT_SNAPSHOT);
            assertThat(repaired.addedFiles()).extracting(file -> file.filePath())
                    .containsExactly("data-object-1", "data-object-2", "data-object-3");
            assertThat(repaired.removedFiles()).isEmpty();
            assertThat(repaired.forceReplacement()).isTrue();
            assertThat(repaired.isolateUntrustedNativeBase()).isTrue();
            assertThat(indexes.findActiveIndexGeneration(INDEX)).contains(damaged);

            NativeIndexCoverageRepairIntegrationTest.verifyCommittedReplacement(
                    handler, event, indexes, builds, damaged);
        } finally {
            handler.close();
            coordinator.close();
            registry.shutdown();
        }
    }

    void publishTwoPartitions(
            DataSource dataSource,
            PostgresGenerationJobStore builds,
            JdbcIndexGenerationPublicationStore publications,
            JdbcIndexMetadataStore indexes) {
        publishTwoPartitions(dataSource, builds, publications, indexes,
                BuiltInCapabilityCatalog.diskAnnArtifactFormat());
    }

    private void publishTwoPartitions(
            DataSource dataSource,
            PostgresGenerationJobStore builds,
            JdbcIndexGenerationPublicationStore publications,
            JdbcIndexMetadataStore indexes,
            ArtifactFormatRef format) {
        publishTwoPartitions(dataSource, builds, publications, indexes, format, fixtureDependencies(), false);
    }

    private void publishTwoPartitions(DataSource dataSource, PostgresGenerationJobStore builds,
            JdbcIndexGenerationPublicationStore publications, JdbcIndexMetadataStore indexes,
            ArtifactFormatRef format, GenerationDependencySet dependencySet, boolean pinnedFixture) {
        var executions = new GenerationExecutionFixtures(dataSource);
        buildStart = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        List<GenerationPage> pages = List.of(page("page-1", "data-object-1", 0), page("page-2", "data-object-2", 1));
        GenerationJob job = new GenerationJob(
                TENANT, JOB, INDEX, GenerationOutputTypeIds.VECTOR_INDEX,
                "0", TABLE.toString(), SNAPSHOT, GenerationExecutionKind.BUILD,
                dependencySet,
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS,
                NativeIndexOutputFixture.ROOT, format.getFormatId(),
                format.getMajorVersion(), format.getMinorVersion(),
                HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()), format.getWriterBuildId(),
                "", "native-coverage-request", pages.size(), 0, GenerationJobState.QUEUED, 0, START, buildStart, buildStart);
        var dispatch = dispatch(pages, format, dependencySet);
        if (pinnedFixture) {
            bindOriginalFixtureJob(builds, job, dispatch, pages);
        } else {
            builds.createJob(job, dispatch, pages);
        }
        String graphRole = BuiltInCapabilityIdentifiers.HNSW_ARTIFACT_FORMAT_ID.equals(format.getFormatId())
                ? "HNSW_GRAPH" : "DISKANN_GRAPH";
        completePage(builds, executions, pages.get(0), 11, graphRole);
        completePage(builds, executions, pages.get(1), 0, graphRole);
        var claim = builds.claimReadyForPublication(
                TENANT, JOB, executions.takeOwnership(TENANT, JOB, "publisher", 9),
                9, Duration.ofSeconds(30), buildStart.plusSeconds(10)).orElseThrow();
        publications.publishClaimed(claim, "publisher", 9, buildStart.plusSeconds(11));
        assertThat(indexes.findIndex(INDEX).orElseThrow().state()).isEqualTo(IndexState.READY);
    }

    private void completePage(
            PostgresGenerationJobStore builds, GenerationExecutionFixtures executions,
            GenerationPage page, long rows, String graphRole) {
        var lease = builds.claimNextPage(
                TENANT, JOB, executions.takeOwnership(TENANT, JOB, "builder", 7),
                7, Duration.ofSeconds(30), buildStart.plusSeconds(1)).orElseThrow();
        assertThat(lease.pageId()).isEqualTo(page.pageId());
        assertThat(builds.completePage(VersionedIndexReportFixture.completion(temporaryDirectory,
                builds.findJob(TENANT, JOB).orElseThrow(), lease, List.of(
                        output("graph-" + page.pageId(), graphRole, page.pageId(), 0,
                                GenerationOutputScope.SOURCE_OBJECT, rows),
                        output("vectors-" + page.pageId(), "RAW_VECTORS", page.pageId(), 1,
                                GenerationOutputScope.SOURCE_OBJECT, rows),
                        output("locators-" + page.pageId(), "ROW_LOCATORS", page.pageId(), 2,
                                GenerationOutputScope.SOURCE_OBJECT, rows)),
                buildStart.plusSeconds(2)))).isTrue();
    }

    private static GenerationOutput output(
            String objectId, String role, String pageId, int ordinal,
            GenerationOutputScope scope, long rows) {
        String sourceId = pageId.equals("page-1") ? "data-object-1" : "data-object-2";
        return new GenerationOutput(
                objectId, NativeIndexOutputFixture.ROOT + "/" + objectId, role,
                scope == GenerationOutputScope.SOURCE_OBJECT ? sourceId : pageId,
                ordinal, scope, 100, rows, "b".repeat(64), "");
    }

    private static GenerationPage page(String pageId, String sourceId, int partition) {
        return new GenerationPage(
                JOB, pageId, 0, partition, partition, GenerationPageKind.SOURCE_MAP,
                List.of(GenerationSplit.of(sourceId, canonicalSplit(sourceId, SNAPSHOT).toByteArray())),
                List.of(), 5);
    }

    static DataSplit canonicalSplit(String sourceId, String snapshot) {
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "fixture", TABLE.toString(), snapshot, sourceId,
                "file:///source/" + sourceId + ".parquet", 0, 100, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET).build()));
    }

    private static GenerationDispatchSpec dispatch(List<GenerationPage> pages, ArtifactFormatRef format,
            GenerationDependencySet dependency) {
        var output = ArtifactWriteBinding.newBuilder()
                .setArtifactId(INDEX).setArtifactType(GenerationOutputTypeIds.VECTOR_INDEX)
                .setGeneration("0").setSourceId(TABLE.toString()).setSourceSnapshot(SNAPSHOT)
                .setStagingUri(NativeIndexOutputFixture.ROOT).setFormat(format)
                .setStorageAuthority(NativeIndexOutputFixture.storageAuthority(NativeIndexOutputFixture.ROOT))
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD)
                .setEmptyPartitionPolicy(ArtifactEmptyPartitionPolicy.ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS)
                .addAllDependencies(dependency.dependencies().stream().map(item -> ArtifactDependency.newBuilder()
                        .setKind(item.kind()).setId(item.id()).setVersion(item.version()).build()).toList())
                .setDependencySetChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(dependency.sha256()))));
        byte[] bindings = OperatorBindingSet.newBuilder().addBindings(OperatorBinding.newBuilder()
                .setPlanNodeId("build-1").setCapability(
                        BuiltInCapabilityIdentifiers.HNSW_ARTIFACT_FORMAT_ID.equals(format.getFormatId())
                                ? BuiltInCapabilityCatalog.hnswArtifactBuildPlanRef()
                                : BuiltInCapabilityCatalog.diskAnnArtifactBuildPlanRef())
                .setOutputArtifact(output)).build().toByteArray();
        return GenerationDispatchSpecFactory.create(
                JOB, GenerationStageGraphFactory.forArtifactPages(
                        "plan".getBytes(StandardCharsets.UTF_8), bindings, pages, List.of()),
                TENANT, "native-builder", authority(),
                new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
    }

    static DeferredAuthorizationScope authority() {
        return DeferredAuthorizationScope.raw(TABLE, Set.of("embedding"), TABLE);
    }

    static IndexDescriptor descriptor(IndexState state) {
        return descriptor(state, "DISK_ANN");
    }

    private static IndexDescriptor descriptor(IndexState state, String algorithm) {
        return new IndexDescriptor(
                INDEX, "native_idx", TABLE.catalog(), TABLE.schema(), TABLE.table(),
                List.of("embedding"), IndexType.VECTOR, Map.of("algorithm", algorithm),
                state, null, 0, SNAPSHOT, null, START, START, TENANT)
                .withSourceSchemaFingerprint(IndexSchemaFingerprint.of(List.of("embedding"), NativeIndexCoverageReadMetadata.columns()));
    }

    static SnapshotAwareMetadata snapshotMetadata() {
        return new SnapshotAwareMetadata() {
            @Override
            public boolean snapshotAppliesDeletes(String snapshotId) {
                return true;
            }

            @Override
            public Optional<String> currentSnapshotId() {
                return Optional.of(SNAPSHOT);
            }

            @Override
            public Optional<CurrentSnapshotFiles> currentSnapshotFiles() {
                return Optional.of(new CurrentSnapshotFiles(SNAPSHOT, files()));
            }

            @Override
            public List<SnapshotDataFile> listFilesAtSnapshot(String snapshotId) {
                assertThat(snapshotId).isEqualTo(SNAPSHOT);
                return files();
            }

            @Override
            public SnapshotRelation relation(String leftSnapshotId, String rightSnapshotId) {
                throw new AssertionError("Same-snapshot consistency does not compare lineage");
            }

            @Override
            public SnapshotAdvance observeAdvance(String fromSnapshotId, String toSnapshotId) {
                throw new AssertionError("Same-snapshot consistency does not advance lineage");
            }

            @Override
            public SnapshotFileDelta diffFiles(String fromSnapshotId, String toSnapshotId) {
                throw new AssertionError("Same-snapshot consistency does not diff files");
            }
        };
    }

    private static SnapshotAwareMetadata forwardSnapshotMetadata() {
        return forwardSnapshotMetadata(false);
    }

    private static SnapshotAwareMetadata forwardSnapshotMetadata(boolean drift) {
        List<SnapshotDataFile> target = new java.util.ArrayList<>(files());
        target.add(new SnapshotDataFile("data-object-3", 7, 100, "parquet"));
        if (drift) {
            target.add(new SnapshotDataFile("unexpected-object", 9, 100, "parquet"));
        }
        List<SnapshotDataFile> targetFiles = List.copyOf(target);
        return new SnapshotAwareMetadata() {
            @Override
            public boolean snapshotAppliesDeletes(String snapshotId) {
                return true;
            }

            @Override
            public Optional<String> currentSnapshotId() {
                return Optional.of(NEXT_SNAPSHOT);
            }

            @Override
            public Optional<CurrentSnapshotFiles> currentSnapshotFiles() {
                return Optional.of(new CurrentSnapshotFiles(NEXT_SNAPSHOT, targetFiles));
            }

            @Override
            public List<SnapshotDataFile> listFilesAtSnapshot(String snapshotId) {
                return targetFiles;
            }

            @Override
            public SnapshotRelation relation(String leftSnapshotId, String rightSnapshotId) {
                return SnapshotRelation.LEFT_ANCESTOR;
            }

            @Override
            public SnapshotAdvance observeAdvance(String fromSnapshotId, String toSnapshotId) {
                assertThat(fromSnapshotId).isEqualTo(SNAPSHOT);
                assertThat(toSnapshotId).isEqualTo(NEXT_SNAPSHOT);
                return new SnapshotAdvance(SnapshotRelation.LEFT_ANCESTOR, targetFiles,
                        drift ? new SnapshotFileDelta(List.of(), List.of())
                                : new SnapshotFileDelta(List.of(targetFiles.get(2)), List.of()));
            }

            @Override
            public SnapshotFileDelta diffFiles(String fromSnapshotId, String toSnapshotId) {
                throw new AssertionError("Commit handling uses one lineage observation");
            }
        };
    }

    private static List<SnapshotDataFile> files() {
        return List.of(
                new SnapshotDataFile("data-object-1", 11, 100, "parquet"),
                new SnapshotDataFile("data-object-2", 0, 100, "parquet"));
    }

    static CatalogRegistry registry(SnapshotAwareMetadata snapshots) {
        return registry(snapshots, true);
    }

    static CatalogRegistry registry(SnapshotAwareMetadata snapshots, boolean inventoryAvailable) {
        CatalogDescriptor descriptor = new CatalogDescriptor(
                TABLE.catalog(), CatalogType.CONNECTOR, "fixture", CatalogState.ACTIVE,
                Map.of(), "", Set.of());
        var connector = new Connector() {
            @Override
            public ConnectorMetadata getMetadata(ConnectorSession session) {
                return new NativeIndexCoverageReadMetadata(TABLE, snapshots, inventoryAvailable);
            }

            @Override
            public ConnectorSplitManager getSplitManager() {
                return (transaction, session, table, filter, constraint) -> new ConnectorSplitSource() {
                    private final String snapshot = ((NativeIndexCoverageReadMetadata.Handle) table).snapshot().isBlank()
                            ? snapshots.currentSnapshotId().orElseThrow()
                            : ((NativeIndexCoverageReadMetadata.Handle) table).snapshot();
                    private List<ConnectorSplit> remaining = snapshots.listFilesAtSnapshot(snapshot).stream()
                            .<ConnectorSplit>map(file -> new FixtureSplit(canonicalSplit(file.path(), snapshot)))
                            .toList();
                    @Override public List<ConnectorSplit> getNextBatch(int maxSize) {
                        var next = remaining.stream().limit(maxSize).toList();
                        remaining = remaining.subList(next.size(), remaining.size());
                        return next;
                    }
                    @Override public boolean isFinished() { return remaining.isEmpty(); }
                    @Override public void close() { remaining = List.of(); }
                };
            }

            @Override
            public ConnectorPageSourceProvider getPageSourceProvider() {
                return null;
            }
        };
        CatalogDeploymentRepository deployments = new CatalogDeploymentRepository() {
            @Override
            public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
                    String name, String incarnationId, long revision) {
                return Optional.empty();
            }

            @Override
            public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
            }

            @Override
            public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
                return name.equals(TABLE.catalog()) ? Optional.of(descriptor) : Optional.empty();
            }

            @Override
            public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
                return false;
            }

            @Override
            public List<CatalogDescriptor> listAllCatalogDescriptors() {
                return List.of(descriptor);
            }
        };
        var registry = new CatalogRegistry(
                memoryTableStores(), deployments,
                ignored -> new ConnectorCatalogHandle(descriptor, connector), null, null);
        registry.initialize();
        return registry;
    }

    private record FixtureSplit(DataSplit data) implements CanonicalConnectorSplit {
        @Override public DataSplit toDataSplit() { return data; }
    }

    static IndexBuildCoordinator buildCoordinator() {
        var config = new IndexingConfig("/tmp/native-coverage-build", false, null, null);
        return new IndexBuildCoordinator(new IndexBuildContext(
                config, new IndexEngineRegistry(List.of()), new IndexStorageManager(),
                new IndexSerializer(TypeSerializerRegistry.fromStrategies(List.of()), true)), null);
    }


}
