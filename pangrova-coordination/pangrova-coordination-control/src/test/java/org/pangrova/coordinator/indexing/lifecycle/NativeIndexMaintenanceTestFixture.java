package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.metadata.testinfra.VersionedIndexReportFixture;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeOutputAbsence;

import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.indexing.storage.NativeIndexArtifactLayout;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DurableIndexBuildService;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.NativeIndexOutputFixture;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.LifecycleConfig;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.GenerationExecutionFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.generation.postgresql.job.PostgresGenerationJobStore;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicBoolean;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Real PostgreSQL/SDK maintenance fixture; output reports are metadata-only, not Worker IO. */
final class NativeIndexMaintenanceTestFixture implements AutoCloseable {
    static final String TENANT = "native-maintenance-source";
    static final String INDEX = "native-maintenance-index";
    static final QualifiedTableName SOURCE = new QualifiedTableName("cat", "db", "items");
    static final SchemaTableName NAME = new SchemaTableName("db", "items");

    static QuerySession actor() {
        return new QuerySession("native-maintenance-subject", Map.of(),
                new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    record OriginalPublication(String jobId,
            org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest active,
            org.pangrova.persistence.generation.api.job.SnapshotPinIntent pin) {}

    private final VersionedIndexReportFixture reports;
    final DataSource db;
    final CatalogRegistry registry;
    final JdbcIndexMetadataStore indexes;
    final PostgresGenerationJobStore jobs;
    final ConnectorAccessorResolver accessors;
    final IndexBuildCoordinator coordinator;
    final DurableIndexBuildService service;
    final IndexConsistencyChecker checker;
    final IndexingConfig config;
    final AtomicBoolean interruptAfterPin = new AtomicBoolean();

    NativeIndexMaintenanceTestFixture(DataSource dataSource, Connector connector, Path directory) {
        this(dataSource, connector, directory, "iceberg");
    }

    NativeIndexMaintenanceTestFixture(DataSource dataSource, Connector connector, Path directory, String provider) {
        this(dataSource, connector, directory, provider, true);
    }

    NativeIndexMaintenanceTestFixture(DataSource dataSource, Connector connector, Path directory, String provider, boolean autoRebuild) {
        db = dataSource;
        indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
        jobs = GenerationAuthorityFixtures.artifacts().builds(db);
        GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                DeferredAuthorizationScope.raw(SOURCE, Set.of("embedding"), SOURCE));
        registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
        registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, provider,
                CatalogState.ACTIVE, Map.of(), "", Set.of(TENANT)));
        accessors = new ConnectorAccessorResolver(registry);
        coordinator = NativeIndexCoverageLifecycleIntegrationTest.buildCoordinator();
        service = new DurableIndexBuildService(jobs, indexes, registry, NativeIndexOutputFixture.ROOT, session -> {
            var actual = accessors.forSession(session).resolveSnapshotPinProvider();
            return (org.pangrova.connector.api.metadata.SnapshotPinProvider) Proxy.newProxyInstance(
                    org.pangrova.connector.api.metadata.SnapshotPinProvider.class.getClassLoader(),
                    new Class<?>[] {org.pangrova.connector.api.metadata.SnapshotPinProvider.class},
                    (proxy, method, arguments) -> {
                        try {
                            var result = method.invoke(actual, arguments);
                            if (method.getName().equals("pinSnapshot")
                                    && interruptAfterPin.compareAndSet(true, false)) {
                                throw new IllegalStateException("fixture interrupted after actual physical pin");
                            }
                            return result;
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }, NativeIndexOutputFixture::admit);
        config = new IndexingConfig(directory.toString(), false, null,
                new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, autoRebuild, 2), null));
        checker = checker(autoRebuild, "native-maintenance");
        reports = new VersionedIndexReportFixture(directory);
    }

    IndexConsistencyChecker checker(boolean autoRebuild, String leader) {
        var settings = new IndexingConfig(config.baseIndexPath(), false, null,
                new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, autoRebuild, 2), null));
        return new IndexConsistencyChecker(new IndexConsistencyContext(
                indexes, new IndexBuildServices(coordinator, service), accessors, settings,
                new MaintenanceLeaderElection(new InMemoryDistributedLease(), leader)), null);
    }

    /** Actual source change between the selected-source observation and coverage read. */
    void checkDuringCoverage(Runnable mutate) {
        var changed = new AtomicBoolean();
        var observing = (IndexMetadataStore) Proxy.newProxyInstance(IndexMetadataStore.class.getClassLoader(),
                new Class<?>[] {IndexMetadataStore.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("getNativeIndexSourcePaths")
                            && changed.compareAndSet(false, true)) {
                        mutate.run();
                    }
                    try {
                        return method.invoke(indexes, arguments);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
        var logger = (Logger) org.slf4j.LoggerFactory.getLogger(IndexConsistencyChecker.class);
        var records = new ListAppender<ILoggingEvent>();
        records.start();
        logger.addAppender(records);
        try (var observer = new IndexConsistencyChecker(new IndexConsistencyContext(
                observing, new IndexBuildServices(coordinator, service), accessors, config,
                new MaintenanceLeaderElection(new InMemoryDistributedLease(), "source-change-observer")), null)) {
            observer.checkAll();
            assertThat(changed).isTrue();
            assertThat(records.list)
                    .noneMatch(event -> event.getFormattedMessage().startsWith(
                            "action=consistency_check indexId=" + INDEX))
                    .noneMatch(event -> event.getFormattedMessage().startsWith(
                            "action=index_marked_stale indexId=" + INDEX));
        } finally {
            logger.detachAppender(records);
            records.stop();
        }
    }

    org.pangrova.connector.api.index.SnapshotAwareMetadata.CurrentSnapshotFiles actualSnapshotFiles() {
        return accessors.forSession(SessionContextConverter.toConnectorSession(actor(), "cat", "db"))
                .resolveSnapshotAwareMetadata("cat", "db", "items").currentSnapshotFiles().orElseThrow();
    }

    void commitEvent(String snapshot, CommitEventType type, List<String> added, List<String> removed) {
        commitEvent(snapshot, type, added, removed, true);
    }

    void commitEvent(String snapshot, CommitEventType type, List<String> added, List<String> removed,
            boolean acknowledged) {
        var leader = new MaintenanceLeaderElection(new InMemoryDistributedLease(), "empty-commit-test");
        try (var handler = new IndexCommitHandler(new IndexCommitContext(
                indexes, new IndexBuildServices(coordinator, service), accessors), null, leader, 8)) {
            handler.onCommit(new CommitEvent(TENANT, "cat", "db", "items", added, removed,
                    Instant.now(), snapshot, type, null));
            handler.pollCommitLogOnce();
            assertThat(indexes.pollUnprocessedCommitEvents(8, leader.acquireOrRenewEpoch().orElseThrow()).isEmpty())
                    .isEqualTo(acknowledged);
        }
    }

    OriginalPublication publishCurrent() {
        var selected = current();
        var snapshot = selected.snapshotId().isPresent()
                ? Long.toString(selected.snapshotId().orElseThrow())
                : SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT;
        return original(publish(snapshot, selected));
    }

    void assertNoReplacement(OriginalPublication original, String snapshot, IndexState expected) {
        assertThat(indexes.findIndex(INDEX).orElseThrow()).satisfies(descriptor -> {
            assertThat(descriptor.state()).isEqualTo(expected);
            assertThat(descriptor.generation()).isZero();
        });
        assertThat(indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, snapshot)).isEmpty();
        assertThat(indexes.findActiveIndexGeneration(INDEX)).contains(original.active());
        assertThat(jobs.findSnapshotPinForJob(TENANT, original.jobId())).contains(original.pin());
    }

    OriginalPublication original(String jobId) {
        return new OriginalPublication(jobId, indexes.findActiveIndexGeneration(INDEX).orElseThrow(),
                jobs.findSnapshotPinForJob(TENANT, jobId).orElseThrow());
    }

    void assertFreshReplacement(OriginalPublication original, String snapshot, int expectedPages) {
        assertThat(indexes.findActiveIndexGeneration(INDEX)).contains(original.active());
        assertQueuedReplacement(original, snapshot, expectedPages);
    }

    void assertRetiredReplacement(OriginalPublication original, String snapshot, int expectedPages) {
        assertThat(indexes.findActiveIndexGeneration(INDEX)).isEmpty();
        assertQueuedReplacement(original, snapshot, expectedPages);
    }

    void assertRetired(OriginalPublication original, String reason) {
        assertThat(indexes.findActiveIndexGeneration(INDEX)).isEmpty();
        assertThat(indexes.findIndex(INDEX).orElseThrow()).satisfies(descriptor -> {
            assertThat(descriptor.state()).isEqualTo(IndexState.STALE);
            assertThat(descriptor.staleReason()).isEqualTo(reason);
            assertThat(descriptor.generation()).isEqualTo(original.active().generation());
            assertThat(descriptor.lastIndexedSnapshotId()).isEqualTo(original.active().sourceSnapshot());
        });
        assertThat(jobs.findSnapshotPinForJob(TENANT, original.jobId())).contains(original.pin());
        assertThat(jobs.findPublishedGeneration(TENANT, INDEX, Integer.toString(original.active().generation()),
                original.active().sourceSnapshot())).isPresent();
    }

    private void assertQueuedReplacement(OriginalPublication original, String snapshot, int expectedPages) {
        assertQueuedReplacement(original, snapshot, expectedPages, original.pin());
    }

    void assertRetiredReplacementWithOriginalPinState(OriginalPublication original, String snapshot,
            int expectedPages, org.pangrova.persistence.generation.api.job.SnapshotPinIntent oldPin) {
        assertThat(indexes.findActiveIndexGeneration(INDEX)).isEmpty();
        assertQueuedReplacement(original, snapshot, expectedPages, oldPin);
    }

    private void assertQueuedReplacement(OriginalPublication original, String snapshot, int expectedPages,
            org.pangrova.persistence.generation.api.job.SnapshotPinIntent oldPin) {
        assertThat(original.pin().state()).isEqualTo(SnapshotPinState.PINNED);
        String attempt = indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, snapshot).orElseThrow();
        var descriptor = indexes.findIndex(INDEX).orElseThrow()
                .withGeneration(1, Instant.now()).withBuildSnapshotId(snapshot, Instant.now());
        String jobId = NativeIndexArtifactLayout.attempt(TENANT, descriptor, attempt).jobId();
        var job = jobs.findJob(TENANT, jobId).orElseThrow();
        assertThat(job.expectedPages()).isEqualTo(expectedPages);
        var selected = current();
        assertThat(job.dependencySet().nativeSourceIdentity("cat.db.items", snapshot))
                .contains(new NativeSourceIdentity(selected.sourceIdentity(),
                        selected.physicalOwner().orElseThrow().identity()));
        assertThat(jobs.findSnapshotPinForJob(TENANT, jobId).orElseThrow().state())
                .isEqualTo(SnapshotPinState.PINNED);
        assertThat(jobs.findSnapshotPinForJob(TENANT, original.jobId())).contains(oldPin);
    }

    void reclaimRetiredOutputs(OriginalPublication original, Instant cutoff) {
        Instant now = cutoff.plus(Duration.ofHours(2));
        assertThat(jobs.claimSnapshotPinCleanup(TENANT, original.pin().pinOwner(), cutoff, cutoff, now)).isEmpty();
        var publication = indexes.pollNativeRetiredPublications(TENANT, cutoff, 1).get(0);
        assertThat(publication.jobId()).isEqualTo(original.jobId());
        assertThat(publication.pinOwner()).isEqualTo(original.pin().pinOwner());
        indexes.withIndexLifecycleLock(INDEX, () -> {
            Runnable current = () -> assertThat(jobs.findSnapshotPinForJob(TENANT, original.jobId())
                    .orElseThrow().state()).isEqualTo(SnapshotPinState.PINNED);
            assertThat(indexes.reserveNativeRetirementAttempt(publication, current)).isTrue();
            assertThat(indexes.sealNativeRetirement(publication, cutoff, current)).isFalse();
            var outputs = indexes.readPendingNativeOutputs(publication, 4, current).orElseThrow();
            assertThat(outputs).hasSize(3);
            assertThat(indexes.reserveNativeOutputReclaim(publication, 4, outputs, current)).isTrue();
            var observations = outputs.stream().map(output -> new NativeOutputAbsence(publication, output,
                    reports.reclaim(output.revision(), output.checksumSha256()))).toList();
            assertThat(indexes.recordNativeOutputAbsence(publication, 4, observations, cutoff, current)).isTrue();
            assertThat(indexes.readPendingNativeOutputs(publication, 4, current).orElseThrow()).isEmpty();
            assertThat(indexes.sealNativeRetirement(publication, cutoff, current)).isTrue();
        });
    }

    void ageUnboundIntent(String owner) throws Exception {
        var old = java.time.OffsetDateTime.ofInstant(Instant.now().minus(Duration.ofHours(2)),
                java.time.ZoneOffset.UTC);
        try (var connection = db.getConnection(); var update = connection.prepareStatement(
                "UPDATE artifact_snapshot_pins SET created_at=?,updated_at=? WHERE pin_owner=?")) {
            update.setObject(1, old);
            update.setObject(2, old);
            update.setString(3, owner);
            assertThat(update.executeUpdate()).isEqualTo(1);
        }
    }

    org.pangrova.connector.api.metadata.table.ConnectorReadSelection current() {
        return accessors.forSession(SessionContextConverter.toConnectorSession(actor(), "cat", "db"))
                .selectCurrentRead("cat", NAME).orElseThrow();
    }

    String publish(String snapshot, org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        String attempt = java.util.UUID.randomUUID().toString();
        var descriptor = new IndexDescriptor(INDEX, INDEX, "cat", "db", "items", List.of("embedding"),
                IndexType.VECTOR, Map.of("algorithm", "HNSW", "metric", "COSINE"), IndexState.BUILDING,
                null, 0, snapshot, null, now, now, TENANT).withSourceSchemaFingerprint(
                        IndexSchemaFingerprint.of(List.of("embedding"), selected.schemaIdentity().orElseThrow().fields()));
        indexes.registerNativeIndex(descriptor, attempt, "builder");
        String jobId = service.submit(descriptor, SOURCE, actor(), attempt);
        var job = jobs.findJob(TENANT, jobId).orElseThrow();
        var executions = new GenerationExecutionFixtures(db);
        assertThat(job.expectedPages()).isEqualTo(
                SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(snapshot) ? 0 : 1);
        if (job.expectedPages() != 0) {
            var lease = jobs.claimNextPage(TENANT, jobId, executions.takeOwnership(TENANT, jobId, "builder", 7),
                    7, Duration.ofMinutes(1), Instant.now()).orElseThrow();
            // Metadata publication fixture only: original SDK-allocated split
            // and durable owner are real, test object reports do not claim Native IO.
            var canonical = lease.splits().get(0);
            String sourceId = canonical.dataObjectId();
            assertThat(jobs.completePage(reports.publish(job, lease, List.of(
                            fixtureOutput(job.stagingUri(), sourceId, "HNSW_GRAPH", 0),
                            fixtureOutput(job.stagingUri(), sourceId, "RAW_VECTORS", 1),
                            fixtureOutput(job.stagingUri(), sourceId, "ROW_LOCATORS", 2)),
                    Instant.now()))).isTrue();
        }
        var claim = jobs.claimReadyForPublication(TENANT, jobId,
                executions.takeOwnership(TENANT, jobId, "publisher", 9), 9,
                Duration.ofMinutes(1), Instant.now()).orElseThrow();
        GenerationAuthorityFixtures.artifacts().indexPublications(db).publishClaimed(
                claim, "publisher", 9, Instant.now());
        return jobId;
    }

    private static GenerationOutput fixtureOutput(String staging, String source, String role, int ordinal) {
        return new GenerationOutput(role, staging + "/" + role, role, source, ordinal,
                GenerationOutputScope.SOURCE_OBJECT, 100, 1, "b".repeat(64), "");
    }

    @Override public void close() {
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null, checker::close, coordinator::close,
                service::close, registry::shutdown, reports::close);
    }

}
