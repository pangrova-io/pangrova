package org.pangrova.testing.integration.e2e.streaming;

import org.pangrova.server.coordinator.bootstrap.CoordinatorCdcTestDriver;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.coordinator.query.task.DefaultWriteCommitReconciler;
import org.pangrova.coordinator.query.task.report.CanonicalTaskReportValidator;
import org.pangrova.coordinator.query.task.write.WriteCommitRecoveryService;
import org.pangrova.coordinator.streaming.CdcStreamExecution;
import org.pangrova.coordinator.streaming.CdcTaskCompletionRegistry;
import org.pangrova.coordinator.streaming.CdcTaskPlanner;
import org.pangrova.coordinator.streaming.CdcWriteAuthority;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.query.postgresql.transaction.JdbcCdcPreparedExecutionStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitQuarantineStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.cdc.BoundCdcPageSinkWriter;
import org.pangrova.streaming.cdc.CdcRangeBatchWriter;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.worker.CdcWorkerTaskBackend;
import org.pangrova.streaming.worker.CdcWorkerTaskOptions;
import org.pangrova.streaming.worker.CdcWorkerTaskResources;
import org.pangrova.streaming.worker.CdcWorkerTaskResourcesProvider;
import org.pangrova.streaming.worker.ConfiguredCdcWorkerTaskResourcesProvider;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.worker.catalog.CatalogResourceResolver;
import org.pangrova.testfixtures.iceberg.IcebergCdcSdkTestTable;
import org.pangrova.testfixtures.tableformat.PaimonCdcSdkTestTable;
import org.pangrova.testing.testkit.tableformat.CdcSdkTestTable;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Actual JDBC format SDK publication, original Worker-JVM join, and PostgreSQL successor recovery.
 * Transport is a local component fixture; source records can use an independently configured live Kafka broker.
 * This does not qualify remote or Native placement.
 */
class CdcPreparedSdkRecoveryIntegrationTest extends ContainerTestBase {
    private static final String CATALOG = "lake";
    private static final String TENANT = "tenant";
    private static final String PRINCIPAL = "creator";
    private static final String COORDINATOR = "coordinator";
    private static final TopicPartitionOffset PARTITION = new TopicPartitionOffset("orders", 0);
    private static final CdcSourceInventory INVENTORY = new CdcSourceInventory("fixture", "local-cdc-source",
            List.of(new CdcSourceInventory.PartitionExtent("orders", 0, 0, 2)));
    private static final List<String> BEFORE = List.of("1:x:4", "2:x:8");
    private static final List<String> AFTER = List.of("1:q:9");

    private record LocalMergeCase(List<String> expectedRows, List<String> stagingTrace) {
        private static final LocalMergeCase ORDINARY = new LocalMergeCase(AFTER,
                List.of("open", "poll", "UPDATE_BEFORE", "UPDATE_AFTER", "poll", "DELETE", "finish", "close"));
        private static final LocalMergeCase EXACT_INTEGERS = new LocalMergeCase(
                List.of("1:x:4", "2:x:8", "4611686018427387904:q:9"),
                List.of("open", "poll", "INSERT", "poll", "UPDATE_BEFORE", "UPDATE_AFTER", "finish", "close"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void successorRecoversOriginalPreparedSdkPublication(boolean published, @TempDir Path directory)
            throws Exception {
        verify((PGSimpleDataSource) MigratedPostgres.create(), directory, published);
    }

    static void verify(PGSimpleDataSource db, Path directory, boolean published) throws Exception {
        verify(db, directory, published, Map.of());
    }

    static void verify(PGSimpleDataSource db, Path directory, boolean published,
            Map<String, String> kafkaProperties) throws Exception {
        verify(db, new PaimonCdcSdkTestTable(directory, db.getURL(), db.getUser(),
                db.getPassword() == null ? "" : db.getPassword()), published, kafkaProperties);
    }

    static void verifyIceberg(PGSimpleDataSource db, Path directory, boolean published,
            Map<String, String> kafkaProperties) throws Exception {
        verify(db, new IcebergCdcSdkTestTable(CATALOG, directory, db.getURL(), db.getUser(),
                db.getPassword() == null ? "" : db.getPassword()), published, kafkaProperties);
    }

    static void verifyLocalMerge(PGSimpleDataSource db, Path directory, Map<String, String> kafkaProperties)
            throws Exception {
        verify(db, new PaimonCdcSdkTestTable(directory, db.getURL(), db.getUser(),
                db.getPassword() == null ? "" : db.getPassword()), false, kafkaProperties, Optional.of(LocalMergeCase.ORDINARY));
    }

    static void verifyLocalIcebergMerge(PGSimpleDataSource db, Path directory, Map<String, String> kafkaProperties)
            throws Exception {
        verify(db, new IcebergCdcSdkTestTable(CATALOG, directory, db.getURL(), db.getUser(),
                db.getPassword() == null ? "" : db.getPassword()), false, kafkaProperties, Optional.of(LocalMergeCase.ORDINARY));
    }

    static void verifyLocalExactMerge(PGSimpleDataSource db, Path directory, Map<String, String> kafkaProperties)
            throws Exception {
        verify(db, new PaimonCdcSdkTestTable(directory, db.getURL(), db.getUser(),
                db.getPassword() == null ? "" : db.getPassword()),
                false, kafkaProperties, Optional.of(LocalMergeCase.EXACT_INTEGERS));
    }

    static void verifyLocalIcebergExactMerge(PGSimpleDataSource db, Path directory,
            Map<String, String> kafkaProperties) throws Exception {
        verify(db, new IcebergCdcSdkTestTable(CATALOG, directory, db.getURL(), db.getUser(),
                db.getPassword() == null ? "" : db.getPassword()),
                false, kafkaProperties, Optional.of(LocalMergeCase.EXACT_INTEGERS));
    }

    static void verifyDeclaredKeyMerge(PGSimpleDataSource db, Path directory, String bootstrap,
            boolean iceberg, boolean local) throws Exception {
        CdcSdkTestTable table = iceberg
                ? new IcebergCdcSdkTestTable(CATALOG, directory, db.getURL(), db.getUser(),
                        db.getPassword() == null ? "" : db.getPassword())
                : new PaimonCdcSdkTestTable(directory, db.getURL(), db.getUser(),
                        db.getPassword() == null ? "" : db.getPassword());
        var declared = CdcDeclaredKeyJournalFixture.produce(bootstrap);
        verify(db, table, false, declared.properties(), local ? Optional.of(LocalMergeCase.ORDINARY) : Optional.empty(),
                Optional.of(declared));
    }

    private static void verify(PGSimpleDataSource db, CdcSdkTestTable table, boolean published,
            Map<String, String> kafkaProperties) throws Exception {
        verify(db, table, published, kafkaProperties, Optional.empty());
    }

    private static void verify(PGSimpleDataSource db, CdcSdkTestTable table, boolean published,
            Map<String, String> kafkaProperties, Optional<LocalMergeCase> local) throws Exception {
        verify(db, table, published, kafkaProperties, local, Optional.empty());
    }

    private static void verify(PGSimpleDataSource db, CdcSdkTestTable table, boolean published,
            Map<String, String> kafkaProperties, Optional<LocalMergeCase> local,
            Optional<CdcDeclaredKeyJournalFixture> declared) throws Exception {
        long base = table.initialize();
        var descriptor = new CatalogDescriptor(CATALOG, CatalogType.CONNECTOR, table.storageContract().provider(),
                CatalogState.ACTIVE,
                table.configuration(), "", Set.of(TENANT)).withStorageContract(table.storageContract());
        var coordinator = openCatalog(table, descriptor);
        try {
            var worker = openCatalog(table, descriptor);
            try {
                recoverSdkPublication(db, table, coordinator, worker, base, published, kafkaProperties, local, declared);
                declared.ifPresent(CdcDeclaredKeyJournalFixture::assertObserved);
            } finally {
                worker.shutdown();
            }
        } finally {
            coordinator.shutdown();
        }
    }

    private static ConnectorCatalogHandle openCatalog(CdcSdkTestTable table, CatalogDescriptor descriptor) {
        return new ConnectorCatalogHandle(descriptor, table.openConnector(CATALOG), table.storageContract());
    }

    private static void recoverSdkPublication(PGSimpleDataSource db, CdcSdkTestTable table,
            ConnectorCatalogHandle catalog, ConnectorCatalogHandle worker, long base, boolean published,
            Map<String, String> kafkaProperties, Optional<LocalMergeCase> local,
            Optional<CdcDeclaredKeyJournalFixture> declared) throws Exception {
        boolean kafka = !kafkaProperties.isEmpty();
        var stream = new StreamState("stream-" + UUID.randomUUID(), TENANT, "checkpoint-" + UUID.randomUUID(),
                StreamLifecycleState.RUNNING, "lake.raw.events", kafka ? "kafka" : "fixture",
                kafka ? kafkaProperties : Map.of("topic", "orders"),
                declared.map(CdcDeclaredKeyJournalFixture::format).orElse("canal-json"),
                Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT,UPDATE,DELETE"),
                PRINCIPAL, COORDINATOR, 1L, 1, null, 0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
        var sources = CdcSourceRegistry.discover(CdcPreparedSdkRecoveryIntegrationTest.class.getClassLoader());
        try (var observer = kafka ? sources.open(stream) : null) {
            var initial = kafka ? observer.initialPositions(observer.partitions())
                    : Map.of(PARTITION, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 2, 0));
            Supplier<CdcSourceInventory> inventory = () -> kafka ? observer.exactInventory().orElseThrow() : INVENTORY;
            var observation = new SourceObservation(stream, inventory.get(), initial, inventory);
            declared.ifPresent(contract -> contract.assertInventory(observation.inventory()));
            var converters = declared.map(CdcDeclaredKeyJournalFixture::observingConverters).orElseGet(() ->
                    CdcRecordConverterRegistry.discover(CdcPreparedSdkRecoveryIntegrationTest.class.getClassLoader()));
            recoverObservedPublication(db, table, catalog, worker, base, published, observation, sources, converters,
                    local.map(merge -> new LocalMergeSource(java.util.Objects.requireNonNull(observer), merge)));
        }
    }

    private record SourceObservation(StreamState stream, CdcSourceInventory inventory,
            Map<TopicPartitionOffset, CdcInitialPosition> initial, Supplier<CdcSourceInventory> current) { }

    private static void recoverObservedPublication(PGSimpleDataSource db, CdcSdkTestTable table,
            ConnectorCatalogHandle catalog, ConnectorCatalogHandle worker, long base, boolean published,
            SourceObservation observation, CdcSourceRegistry sources, CdcRecordConverterRegistry converters,
            Optional<LocalMergeSource> local) throws Exception {
        var stream = observation.stream();
        var offsets = new JdbcStreamOffsetStore(db);
        var writes = new JdbcWriteCommitJournal(db);
        var prepared = new JdbcCdcPreparedExecutionStore(db);
        var anchors = new JdbcExecutionAnchorStore(db);
        assertThat(new JdbcStreamStateStore(db).createState(stream)).isTrue();
        assertThat(observation.inventory().partitions()).hasSize(1);
        var extent = observation.inventory().partitions().get(0);
        var partition = new TopicPartitionOffset(extent.topic(), extent.partition());
        var starts = Map.of(partition, 0L);
        var ends = Map.of(partition, extent.endOffset());
        assertThat(extent.beginOffset()).isZero();
        assertThat(extent.endOffset()).isEqualTo("kafka".equals(stream.sourceProvider()) ? 3L : 2L);
        assertThat(offsets.freezeObservedPositions(stream, observation.inventory(), observation.initial()))
                .isEqualTo(starts);
        var leases = new JdbcDistributedLease(db);
        var leader = leases.tryAcquire("coordinator_leader", COORDINATOR, Duration.ofMinutes(5)).orElseThrow();
        var anchor = anchors.tryAcquire("cdc-" + UUID.randomUUID(), COORDINATOR,
                UUID.randomUUID().toString(), Duration.ofMinutes(5)).orElseThrow();

        var session = new Session();
        var writePlan = allocateMerge(stream, catalog, session, base);
        var attempt = TaskAttemptId.newBuilder().setTaskId(anchor.executionId() + "-task")
                .setQueryOrJobId(anchor.executionId()).setPlanEpoch(1).setControlEpoch(1)
                .setFencingToken(anchor.fencingToken()).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(anchor.ownerId()).setOwnerIncarnation(anchor.ownerIncarnation())
                        .setFencingToken(anchor.fencingToken())).build();
        var plan = CdcTaskPlanner.plan(stream, new CdcTaskPlanner.SourceOffsets(observation.inventory()), writePlan,
                starts, extent.endOffset(), extent.endOffset(), 1, attempt,
                SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal(PRINCIPAL).build(),
                StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1_048_576).setJvmHeapBytes(128L * 1024 * 1024).build(),
                System.currentTimeMillis() + 60_000,
                writePlan.outputHandle().tableIdentity().orElseThrow().formatTableUuid(), base);
        assertThat(plan.tasks()).hasSize(1);
        if (local.isPresent()) {
            try {
                executeLocalMerge(db, table, catalog, base, stream, session,
                        new LocalMergePlan(anchor, writePlan, plan, starts, ends), local.orElseThrow(), converters);
            } finally {
                leases.release(leader.leaseKey(), leader.holderId(), leader.epoch());
            }
            return;
        }

        var closed = new AtomicBoolean();
        CdcWorkerTaskResourcesProvider provider = "kafka".equals(stream.sourceProvider())
                ? configuredWorkerResources(worker, sources, stream.sourceProperties(), closed, converters)
                : request -> resources(worker, request, closed);
        var workerId = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var validator = new CanonicalTaskReportValidator();
        try (var taskJournal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 50, 20, 24, 100));
                var backend = new CdcWorkerTaskBackend(provider,
                        new CdcWorkerTaskOptions("kafka".equals(stream.sourceProvider()) ? 1 : 10,
                                Duration.ofMillis(250), Duration.ofSeconds(30)))) {
            var preparedIntent = new AtomicReference<WriteCommitEntry>();
            var execution = new CdcStreamExecution(CdcPreparedWorkerExecutionTest.joinedWorkerDispatch(anchor,
                    workerId, tracker, completions, validator, taskJournal, backend,
                    30_000, () -> assertThat(closed.get()).isTrue()), completions, writes, intent -> {
                        assertThat(writes.getEntry(intent.queryId()).orElseThrow().state())
                                .isEqualTo(WriteCommitState.PENDING);
                        CdcPreparedWorkerExecutionTest.assertReceipt(db, intent.queryId(), intent.commitFingerprint());
                        preparedIntent.set(intent);
                        if (published) {
                            var metadata = catalog.getMetadata(session);
                            var context = metadata.requiresPublicationClaim()
                                    ? writes.publicationContext(intent, anchor.fencingToken()) : intent.commitContext();
                            metadata.finishDistributedWrite(session, writePlan.outputHandle(), intent.fragments(), context);
                        }
                        throw new IllegalStateException("fixture original publisher response interrupted");
                    }, (source, fingerprint) -> {
                        throw new AssertionError("PENDING write must not acknowledge its source");
                    }, Duration.ofSeconds(30), Optional.empty(), prepared::record);
            assertThatThrownBy(() -> execution.execute(plan, writePlan, stream, session, base,
                    System.currentTimeMillis(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                    observation.current())).hasMessageContaining("fixture original publisher response interrupted");

            var intent = preparedIntent.get();
            assertThat(intent).isNotNull();
            assertThat(writes.getEntry(intent.queryId()).orElseThrow().state()).isEqualTo(WriteCommitState.PENDING);
            assertThat(writes.isCommitted(intent.queryId())).isFalse();
            var originallyPublished = table.publishedSnapshot(intent.commitFingerprint());
            assertThat(originallyPublished.isPresent()).isEqualTo(published);
            assertThat(table.rows(base)).containsExactlyInAnyOrderElementsOf(BEFORE);
            assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(starts);
            assertThat(anchors.yield(anchor)).isTrue();
            leases.release(leader.leaseKey(), leader.holderId(), leader.epoch());
            // The original Worker is joined and both original SDK connector instances exit.
            worker.shutdown();
            catalog.shutdown();

            CdcPreparedWorkerExecutionTest.recoverPrepared(db, anchors, taskJournal, prepared, offsets, stream,
                    anchor, intent, new CdcPreparedWorkerExecutionTest.CheckpointOffsets(starts, ends), (ha, claim) -> {
                        reconcilePublication(db, table, catalog, offsets, stream, intent, starts, ha, claim);
                    });

            assertRecoveredPublication(db, table, base, originallyPublished, anchor, intent, stream, ends);
        }
    }

    private record LocalMergeSource(CdcSourceReader reader, LocalMergeCase scenario) { }

    private record LocalMergePlan(ExecutionAnchor anchor, CdcWriteAuthority.CdcWritePlan write,
            CdcTaskPlanner.CdcTaskPlan tasks, Map<TopicPartitionOffset, Long> starts,
            Map<TopicPartitionOffset, Long> ends) { }

    private static void executeLocalMerge(PGSimpleDataSource db, CdcSdkTestTable table,
            ConnectorCatalogHandle catalog, long base, StreamState stream, ConnectorSession session,
            LocalMergePlan planned, LocalMergeSource source, CdcRecordConverterRegistry converters) throws Exception {
        assertThat(planned.write().outputHandle().requiresSingleCdcRange()).isTrue();
        var anchor = planned.anchor();
        var anchors = new JdbcExecutionAnchorStore(db);
        var writes = new JdbcWriteCommitJournal(db);
        var offsets = new JdbcStreamOffsetStore(db);
        var quarantine = new JdbcWriteCommitQuarantineStore(db);
        var recovery = new WriteCommitRecoveryService(writes,
                new DefaultWriteCommitReconciler(writes, name -> CATALOG.equals(name) ? catalog : null), quarantine);
        var trace = new CdcOrderedStagingTrace();
        var admitted = new AtomicReference<WriteCommitEntry>();
        try (var authority = new CoordinatorExecutionAuthority(anchors, anchor.ownerId(),
                anchor.ownerIncarnation(), Duration.ofMinutes(5))) {
            var executor = CoordinatorCdcTestDriver.localExecution(writes, authority, recovery, quarantine, converters);
            executor.execute(stream, trace.observeCatalog(catalog), session, trace.observeSource(source.reader()),
                    planned.write(), planned.tasks(), anchor, () -> false,
                    () -> assertThat(authority.backend().current(anchor.executionId())).contains(anchor),
                    intent -> {
                        trace.assertOrderedCompletion(source.scenario().stagingTrace());
                        assertThat(writes.getEntry(intent.queryId()).orElseThrow().state())
                                .isEqualTo(WriteCommitState.PENDING);
                        assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(planned.starts());
                        assertThat(intent.fragments()).hasSize(1);
                        var metadata = catalog.getMetadata(session);
                        var publication = metadata.requiresPublicationClaim()
                                ? writes.publicationContext(intent, anchor.fencingToken()) : intent.commitContext();
                        metadata.finishDistributedWrite(session, planned.write().outputHandle(), intent.fragments(),
                                publication);
                        admitted.set(intent);
                    }, (committedSource, fingerprint) -> assertThat(offsets.acknowledgeCommitted(stream, fingerprint))
                            .isEqualTo(planned.ends()), Optional.empty());
            var committed = admitted.get();
            assertThat(writes.isCommitted(committed.queryId())).isTrue();
            var checkpoint = new JdbcWriteCommitJournal(db).findCdcCheckpoint(
                    stream.tenantId(), stream.streamName(), stream.checkpointId()).orElseThrow();
            assertThat(checkpoint.commitFingerprint()).isEqualTo(committed.commitFingerprint());
            assertThat(checkpoint.cdcSource()).isEqualTo(committed.cdcSource());
            assertThat(new JdbcStreamOffsetStore(db).acknowledgeCommitted(stream, checkpoint.commitFingerprint()))
                    .isEqualTo(planned.ends());
            long selected = table.publishedSnapshot(committed.commitFingerprint()).orElseThrow();
            assertThat(table.latestSnapshot()).isEqualTo(selected);
            assertThat(table.rows(base)).containsExactlyInAnyOrderElementsOf(BEFORE);
            assertThat(table.rows(selected)).containsExactlyInAnyOrderElementsOf(source.scenario().expectedRows());
            assertThat(writes.isDeferredWorkAcknowledged(committed.commitFingerprint())).isTrue();
            CoordinatorCdcTestDriver.retireLocalCompletion(anchor, authority);
            assertThat(anchors.isQueryRetired(anchor.executionId())).isTrue();
        }
    }

    private static void assertRecoveredPublication(PGSimpleDataSource db, CdcSdkTestTable table,
            long base, OptionalLong originallyPublished, ExecutionAnchor anchor, WriteCommitEntry intent,
            StreamState stream, Map<TopicPartitionOffset, Long> ends) throws Exception {
        assertThat(new JdbcExecutionAnchorStore(db).isQueryRetired(anchor.executionId())).isTrue();
        assertThat(new JdbcCdcPreparedExecutionStore(db).observe(anchor.executionId())).isEmpty();
        var recovered = new JdbcWriteCommitJournal(db).getReceipt(intent.queryId()).orElseThrow();
        assertThat(recovered.commitFingerprint()).isEqualTo(intent.commitFingerprint());
        assertThat(recovered.cdcSource()).isEqualTo(intent.cdcSource());
        assertThat(new JdbcStreamOffsetStore(db).loadOffsets(stream.streamName())).isEqualTo(ends);
        long selected = table.publishedSnapshot(intent.commitFingerprint()).orElseThrow();
        if (originallyPublished.isPresent()) {
            assertThat(selected).isEqualTo(originallyPublished.orElseThrow());
        }
        assertThat(table.latestSnapshot()).isEqualTo(selected);
        assertThat(table.rows(base)).containsExactlyInAnyOrderElementsOf(BEFORE);
        assertThat(table.rows(selected)).containsExactlyInAnyOrderElementsOf(AFTER);
    }

    private static CdcWriteAuthority.CdcWritePlan allocateMerge(StreamState stream, ConnectorCatalogHandle catalog,
            ConnectorSession session, long base) {
        var writePlan = CdcWriteAuthority.allocate(stream, catalog,
                catalog.getMetadata(session), session, request -> {
            // This isolated fixture's named principal holds these exact declared rights.
            // The compiled declaration and canonical receipt are real, not a fabricated production grant.
            assertThat(request.session().getUser()).isEqualTo(PRINCIPAL);
            assertThat(request.requiredWritePrivileges()).containsExactlyInAnyOrder(
                    Privilege.INSERT, Privilege.UPDATE, Privilege.DELETE);
            var permissions = request.requiredWritePrivileges().stream().map(operation ->
                    new DeferredAuthorizationScope.TablePermission(request.table(), Set.of(), operation,
                            AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())).toList();
            return DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(permissions,
                    Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                            request.compiledDeclaration(), List.of()))));
        });
        assertThat(writePlan.outputHandle().writeBaseSnapshotId()).hasValue(base);
        assertThat(writePlan.writeBinding()).isEqualTo(ConnectorWriteBindingFactory.create(catalog,
                writePlan.outputHandle()));
        return writePlan;
    }

    private static void reconcilePublication(PGSimpleDataSource db, CdcSdkTestTable table,
            ConnectorCatalogHandle catalog, JdbcStreamOffsetStore offsets, StreamState stream, WriteCommitEntry intent,
            Map<TopicPartitionOffset, Long> starts, HighAvailabilityCoordinationService ha, ExecutionAnchor claim) {
        var successor = openCatalog(table, catalog.getDescriptor());
        try {
            var journal = new JdbcWriteCommitJournal(db);
            var quarantine = new JdbcWriteCommitQuarantineStore(db);
            var recovery = new WriteCommitRecoveryService(journal,
                    new DefaultWriteCommitReconciler(journal, name ->
                            CATALOG.equals(name) ? successor : null), quarantine);
            var tokens = Map.of(claim.executionId(), claim.fencingToken());
            var report = recovery.recover(tokens, ha::validateDurableExecutionToken);
            assertThat(report.pending()).isOne();
            assertThat(report.committed()).isOne();
            assertThat(report.aborted()).isZero();
            assertThat(report.quarantined()).isZero();
            assertThat(report.deferredExecutionIds()).isEmpty();
            assertThat(quarantine.exists(intent.queryId(), intent.commitFingerprint())).isFalse();
            assertThat(journal.getReceipt(intent.queryId()).orElseThrow().cdcSource())
                    .isEqualTo(intent.cdcSource());
            assertThat(recovery.recover(tokens, ha::validateDurableExecutionToken).pending()).isZero();
            assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(starts);
        } finally {
            successor.shutdown();
        }
    }

    private static CdcWorkerTaskResourcesProvider configuredWorkerResources(ConnectorCatalogHandle worker,
            CdcSourceRegistry sources, Map<String, String> properties, AtomicBoolean released,
            CdcRecordConverterRegistry converters) {
        var resolver = new CatalogResourceResolver() {
            private CatalogResources bound;
            private String taskId;

            @Override
            public void bindTask(String id, TaskRequest request) {
                assertThat(bound).isNull();
                assertThat(request.getAttempt().getTaskId()).isEqualTo(id);
                var binding = request.getCdcIngest().getWrite();
                var output = binding.getConnector().getOutputHandle();
                var handle = worker.getOutputHandleCodec().deserialize(output.getCodecVersion(),
                        output.getPayload().toByteArray());
                assertThat(ConnectorWriteBindingFactory.create(worker, handle)).isEqualTo(binding);
                bound = new CatalogResources(worker.getPageSinkProvider(), new Session(), handle,
                        output.getWriteColumnNamesList());
                taskId = id;
            }

            @Override
            public CatalogResources resolve(String id) {
                assertThat(taskId).isEqualTo(id);
                assertThat(bound).isNotNull();
                return bound;
            }

            @Override
            public void releaseTask(String id) {
                assertThat(taskId).isEqualTo(id);
                assertThat(bound).isNotNull();
                bound = null;
                taskId = null;
                assertThat(released.compareAndSet(false, true)).isTrue();
            }
        };
        return new ConfiguredCdcWorkerTaskResourcesProvider(sources, converters, resolver, ignored -> properties);
    }

    private static CdcWorkerTaskResources resources(ConnectorCatalogHandle worker, TaskRequest request,
            AtomicBoolean closed) {
        var binding = request.getCdcIngest().getWrite();
        var output = binding.getConnector().getOutputHandle();
        var codec = worker.getOutputHandleCodec();
        var handle = codec.deserialize(output.getCodecVersion(), output.getPayload().toByteArray());
        assertThat(ConnectorWriteBindingFactory.create(worker, handle)).isEqualTo(binding);
        var writer = new BoundCdcPageSinkWriter(worker.getPageSinkProvider(), new Session(), handle);
        var reader = new CdcSourceReader() {
            private boolean delivered;

            @Override public Optional<CdcSourceInventory> exactInventory() { return Optional.of(INVENTORY); }

            @Override public List<SourceRecord> pollBatch(int limit, Duration wait) {
                if (delivered) return List.of();
                delivered = true;
                return List.of(record(0, """
                        {"type":"UPDATE","database":"raw","table":"events","es":1700000000000,
                         "data":[{"id":1,"region":"q","value":9}],"old":[{"region":"x","value":4}]}
                        """), record(1, """
                        {"type":"DELETE","database":"raw","table":"events","es":1700000001000,
                         "data":[{"id":2,"region":"x","value":8}]}
                        """));
            }

            @Override public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
                assertThat(offsets).isEqualTo(Map.of(PARTITION, 0L));
            }

            @Override public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
                throw new AssertionError("Worker cannot acknowledge source offsets");
            }

            @Override public Map<TopicPartitionOffset, Long> endOffsets(Collection<TopicPartitionOffset> partitions) {
                return Map.of(PARTITION, 2L);
            }

            @Override public void close() { closed.set(true); }
        };
        var converter = CdcRecordConverterRegistry.discover(
                CdcPreparedSdkRecoveryIntegrationTest.class.getClassLoader()).get(request.getCdcIngest().getFormatId());
        return new CdcWorkerTaskResources() {
            @Override public CdcSourceReader sourceReader() { return reader; }
            @Override public CdcRecordConverter converter() { return converter; }
            @Override public CdcRangeBatchWriter writer() { return writer; }
            @Override public void close() { reader.close(); }
        };
    }

    private static SourceRecord record(long offset, String value) {
        return new SourceRecord(PARTITION.topic(), PARTITION.partition(), offset, null,
                value.getBytes(StandardCharsets.UTF_8), 1900000000000L);
    }

    private static final class Session implements ConnectorSession {
        @Override public String getUser() { return PRINCIPAL; }
        @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
        @Override public Optional<String> getSchema() { return Optional.of("raw"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", TENANT); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
    }
}
