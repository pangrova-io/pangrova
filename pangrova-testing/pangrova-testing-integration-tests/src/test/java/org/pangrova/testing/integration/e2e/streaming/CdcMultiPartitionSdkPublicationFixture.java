package org.pangrova.testing.integration.e2e.streaming;

import org.pangrova.server.coordinator.bootstrap.CoordinatorCdcTestDriver;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.coordinator.query.task.DefaultWriteCommitReconciler;
import org.pangrova.coordinator.query.task.write.WriteCommitRecoveryService;
import org.pangrova.coordinator.query.task.report.CanonicalTaskReportValidator;
import org.pangrova.coordinator.streaming.CdcStreamExecution;
import org.pangrova.coordinator.streaming.CdcTaskCompletionRegistry;
import org.pangrova.coordinator.streaming.CdcTaskDispatchPort;
import org.pangrova.coordinator.streaming.CdcTaskPlanner;
import org.pangrova.coordinator.streaming.CdcWriteAuthority;
import org.pangrova.coordinator.streaming.CdcWriteCommitCoordinator;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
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
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.streaming.worker.CdcWorkerTaskBackend;
import org.pangrova.streaming.worker.CdcWorkerTaskOptions;
import org.pangrova.streaming.worker.ConfiguredCdcWorkerTaskResourcesProvider;
import org.pangrova.testfixtures.iceberg.IcebergCdcSdkTestTable;
import org.pangrova.testfixtures.tableformat.PaimonCdcSdkTestTable;
import org.pangrova.testing.testkit.tableformat.CdcSdkTestTable;
import org.pangrova.worker.catalog.CatalogResourceResolver;
import org.postgresql.ds.PGSimpleDataSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual two Worker-JVM, three-partition SDK append and durable publication, on in-process transport. */
final class CdcMultiPartitionSdkPublicationFixture {
    private static final String CATALOG = "lake";
    private static final String TENANT = "tenant";
    private static final String PRINCIPAL = "creator";
    private static final String COORDINATOR = "coordinator";
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return PRINCIPAL; }
        @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
        @Override public Optional<String> getSchema() { return Optional.of("raw"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", TENANT); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
    };

    private CdcMultiPartitionSdkPublicationFixture() { }

    static void verify(PGSimpleDataSource db, Path directory, String kafka) throws Exception {
        verify(db, kafka, paimon(db, directory), new BatchProfile(1, 5, false, false));
    }

    static void verifyShortPolls(PGSimpleDataSource db, Path directory, String kafka) throws Exception {
        verify(db, kafka, paimon(db, directory), new BatchProfile(10, 4, true, false));
    }

    static void verifyIcebergShortPolls(PGSimpleDataSource db, Path directory, String kafka) throws Exception {
        var table = new IcebergCdcSdkTestTable(CATALOG, directory, db.getURL(), db.getUser(),
                db.getPassword() == null ? "" : db.getPassword());
        verify(db, kafka, table, new BatchProfile(10, 4, true, false));
    }

    static void verifyLocalShortPolls(PGSimpleDataSource db, Path directory, String kafka) throws Exception {
        verify(db, kafka, paimon(db, directory), new BatchProfile(10, 4, true, true));
    }

    static void verifyLocalIcebergShortPolls(PGSimpleDataSource db, Path directory, String kafka) throws Exception {
        var table = new IcebergCdcSdkTestTable(CATALOG, directory, db.getURL(), db.getUser(),
                db.getPassword() == null ? "" : db.getPassword());
        verify(db, kafka, table, new BatchProfile(10, 4, true, true));
    }

    static void verifyPaimonCanalFloating(PGSimpleDataSource db, Path directory, String kafka) throws Exception {
        verify(db, kafka, paimon(db, directory), new BatchProfile(10, 4, true, false, true));
    }

    static void verifyIcebergCanalFloating(PGSimpleDataSource db, Path directory, String kafka) throws Exception {
        var table = new IcebergCdcSdkTestTable(CATALOG, directory, db.getURL(), db.getUser(),
                db.getPassword() == null ? "" : db.getPassword());
        verify(db, kafka, table, new BatchProfile(10, 4, true, false, true));
    }

    private static CdcSdkTestTable paimon(PGSimpleDataSource db, Path directory) {
        return new PaimonCdcSdkTestTable(directory, db.getURL(), db.getUser(),
                db.getPassword() == null ? "" : db.getPassword());
    }

    private record BatchProfile(int workerRecords, int expectedFragments, boolean shortSourcePolls, boolean local,
            boolean binaryNumerics) {
        private BatchProfile(int workerRecords, int expectedFragments, boolean shortSourcePolls, boolean local) {
            this(workerRecords, expectedFragments, shortSourcePolls, local, false);
        }

        private List<String> expectedRows() {
            return List.of("1:x:4", "2:x:8", "3:q:3", "4:q:4",
                    binaryNumerics ? "4611686018427387904:q:5" : "5:q:5", "6:q:6");
        }
    }

    private static void verify(PGSimpleDataSource db, String kafka, CdcSdkTestTable table, BatchProfile profile)
            throws Exception {
        var properties = produce(kafka, profile);
        long base = table.initialize();
        var descriptor = new CatalogDescriptor(CATALOG, CatalogType.CONNECTOR, table.storageContract().provider(),
                CatalogState.ACTIVE,
                table.configuration(), "", Set.of(TENANT)).withStorageContract(table.storageContract());
        var coordinator = openCatalog(table, descriptor);
        ConnectorCatalogHandle first = null;
        ConnectorCatalogHandle second = null;
        try {
            first = openCatalog(table, descriptor);
            second = openCatalog(table, descriptor);
            var stream = new StreamState("stream-" + UUID.randomUUID(), TENANT,
                    "checkpoint-" + UUID.randomUUID(), StreamLifecycleState.RUNNING, "lake.raw.events",
                    "kafka", properties, "canal-json",
                    Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT"), PRINCIPAL, COORDINATOR,
                    1L, 1, null, 0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
            var sources = CdcSourceRegistry.discover(CdcMultiPartitionSdkPublicationFixture.class.getClassLoader());
            try (var observer = sources.open(stream)) {
                run(new Context(db, table, base, coordinator, List.of(first, second),
                        stream, sources, observer, profile));
            }
        } finally {
            ResourceCloser.closeAll(null, ResourceCloser.present(second, ConnectorCatalogHandle::shutdown),
                    ResourceCloser.present(first, ConnectorCatalogHandle::shutdown), coordinator::shutdown);
        }
    }

    private static ConnectorCatalogHandle openCatalog(CdcSdkTestTable table, CatalogDescriptor descriptor) {
        return new ConnectorCatalogHandle(descriptor, table.openConnector(CATALOG), table.storageContract());
    }

    private record Context(PGSimpleDataSource db, CdcSdkTestTable table, long base,
            ConnectorCatalogHandle coordinator, List<ConnectorCatalogHandle> workers,
            StreamState stream, CdcSourceRegistry sources, CdcSourceReader observer, BatchProfile profile) { }

    private record Stores(JdbcStreamOffsetStore offsets, JdbcWriteCommitJournal writes,
            JdbcCdcPreparedExecutionStore prepared, JdbcExecutionAnchorStore anchors) { }

    private record Planned(ExecutionAnchor anchor, CdcWriteAuthority.CdcWritePlan write,
            CdcTaskPlanner.CdcTaskPlan tasks, Map<TopicPartitionOffset, Long> expectedEnds) { }

    private static void run(Context context) throws Exception {
        var observer = context.observer();
        var inventory = observer.exactInventory().orElseThrow();
        assertThat(inventory.partitions()).hasSize(3);
        var db = context.db();
        var stores = new Stores(new JdbcStreamOffsetStore(db), new JdbcWriteCommitJournal(db),
                new JdbcCdcPreparedExecutionStore(db), new JdbcExecutionAnchorStore(db));
        assertThat(new JdbcStreamStateStore(db).createState(context.stream())).isTrue();
        var starts = stores.offsets().freezeObservedPositions(context.stream(), inventory,
                observer.initialPositions(observer.partitions()));
        String topic = context.stream().sourceProperties().get("topic");
        var expectedEnds = Map.of(new TopicPartitionOffset(topic, 0), 3L,
                new TopicPartitionOffset(topic, 1), 2L, new TopicPartitionOffset(topic, 2), 2L);
        var observedEnds = new HashMap<TopicPartitionOffset, Long>();
        for (var part : inventory.partitions()) {
            observedEnds.put(new TopicPartitionOffset(part.topic(), part.partition()), part.endOffset());
        }
        assertThat(observedEnds).containsExactlyInAnyOrderEntriesOf(expectedEnds);
        var leases = new JdbcDistributedLease(db);
        var leader = leases.tryAcquire("coordinator_leader", COORDINATOR, Duration.ofMinutes(5)).orElseThrow();
        try {
            var anchor = stores.anchors().tryAcquire("cdc-" + UUID.randomUUID(), COORDINATOR,
                    UUID.randomUUID().toString(), Duration.ofMinutes(5)).orElseThrow();
            var write = allocateAppend(context);
            var attempt = TaskAttemptId.newBuilder().setTaskId(anchor.executionId() + "-task")
                    .setQueryOrJobId(anchor.executionId()).setPlanEpoch(1).setControlEpoch(1)
                    .setFencingToken(anchor.fencingToken()).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                            .setOwnerId(anchor.ownerId()).setOwnerIncarnation(anchor.ownerIncarnation())
                            .setFencingToken(anchor.fencingToken())).build();
            var tasks = CdcTaskPlanner.plan(context.stream(), new CdcTaskPlanner.SourceOffsets(inventory), write,
                    starts, 2, 10, 1, attempt,
                    SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal(PRINCIPAL).build(),
                    StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                            .setNativeMemoryBytes(1_048_576).setJvmHeapBytes(128L * 1024 * 1024).build(),
                    System.currentTimeMillis() + 60_000, write.outputHandle().tableIdentity().orElseThrow()
                            .formatTableUuid(), context.base());
            assertThat(tasks.tasks()).hasSize(4);
            var first = tasks.tasks().get(0).getCdcIngest().getRanges(0);
            var second = tasks.tasks().get(1).getCdcIngest().getRanges(0);
            assertThat(first.getPartition()).isEqualTo(second.getPartition());
            assertThat(first.getEndOffset()).isEqualTo(second.getStartOffset());
            var planned = new Planned(anchor, write, tasks, expectedEnds);
            if (context.profile().local()) executeLocal(context, stores, planned);
            else execute(context, stores, planned);
        } finally {
            leases.release(leader.leaseKey(), leader.holderId(), leader.epoch());
        }
    }

    private static CdcWriteAuthority.CdcWritePlan allocateAppend(Context context) {
        var write = CdcWriteAuthority.allocate(context.stream(), context.coordinator(),
                context.coordinator().getMetadata(SESSION), SESSION, request -> {
            // The named principal owns precisely the ordinary fixture's INSERT declaration.
            assertThat(request.session().getUser()).isEqualTo(PRINCIPAL);
            assertThat(request.requiredWritePrivileges()).containsExactly(Privilege.INSERT);
            var permissions = request.requiredWritePrivileges().stream().map(operation ->
                    new DeferredAuthorizationScope.TablePermission(request.table(), Set.of(), operation,
                            AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())).toList();
            return DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(permissions,
                    Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                            request.compiledDeclaration(), List.of()))));
        });
        assertThat(write.outputHandle().writeBaseSnapshotId()).hasValue(context.base());
        assertThat(write.writeBinding()).isEqualTo(ConnectorWriteBindingFactory.create(
                context.coordinator(), write.outputHandle()));
        return write;
    }

    private static void executeLocal(Context context, Stores stores, Planned planned) throws Exception {
        var anchor = planned.anchor();
        try (var authority = new CoordinatorExecutionAuthority(stores.anchors(), anchor.ownerId(),
                anchor.ownerIncarnation(), Duration.ofMinutes(5))) {
            var quarantine = new JdbcWriteCommitQuarantineStore(context.db());
            var recovery = new WriteCommitRecoveryService(stores.writes(), new DefaultWriteCommitReconciler(
                    stores.writes(), name -> CATALOG.equals(name) ? context.coordinator() : null), quarantine);
            var executor = CoordinatorCdcTestDriver.localExecution(stores.writes(), authority, recovery, quarantine,
                    CdcRecordConverterRegistry.discover(CdcMultiPartitionSdkPublicationFixture.class.getClassLoader()));
            var admitted = new AtomicReference<WriteCommitEntry>();
            CdcWriteCommitCoordinator.Publisher publisher = intent -> {
                assertThat(stores.writes().getEntry(intent.queryId()).orElseThrow().state())
                        .isEqualTo(WriteCommitState.PENDING);
                var metadata = context.coordinator().getMetadata(SESSION);
                var publication = metadata.requiresPublicationClaim()
                        ? stores.writes().publicationContext(intent, anchor.fencingToken())
                        : intent.commitContext();
                metadata.finishDistributedWrite(SESSION, planned.write().outputHandle(), intent.fragments(),
                        publication);
                admitted.set(intent);
            };
            executor.execute(context.stream(), context.coordinator(), SESSION, context.observer(), planned.write(),
                    planned.tasks(), anchor, () -> false, () -> assertThat(
                            authority.backend().current(anchor.executionId())).contains(anchor), publisher,
                    (source, fingerprint) -> assertThat(stores.offsets().acknowledgeCommitted(
                            context.stream(), fingerprint)).isEqualTo(planned.expectedEnds()), Optional.empty());
            var committed = admitted.get();
            assertThat(stores.writes().isCommitted(committed.queryId())).isTrue();
            var recovered = new JdbcWriteCommitJournal(context.db()).findCdcCheckpoint(context.stream().tenantId(),
                    context.stream().streamName(), context.stream().checkpointId()).orElseThrow();
            assertThat(recovered.commitFingerprint()).isEqualTo(committed.commitFingerprint());
            assertThat(new JdbcStreamOffsetStore(context.db()).acknowledgeCommitted(context.stream(),
                    recovered.commitFingerprint())).isEqualTo(planned.expectedEnds());
            long selected = context.table().publishedSnapshot(committed.commitFingerprint()).orElseThrow();
            assertThat(context.table().rows(context.base())).containsExactlyInAnyOrder("1:x:4", "2:x:8");
            assertThat(context.table().rows(selected))
                    .containsExactlyInAnyOrderElementsOf(context.profile().expectedRows());
            assertThat(stores.writes().isDeferredWorkAcknowledged(committed.commitFingerprint())).isTrue();
            CoordinatorCdcTestDriver.retireLocalCompletion(anchor, authority);
            assertThat(stores.anchors().isQueryRetired(anchor.executionId())).isTrue();
            assertThat(committed.fragments()).hasSize(context.profile().expectedFragments());
        }
    }

    private static void execute(Context context, Stores stores, Planned planned) throws Exception {
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        try (var journal = new JdbcQueryStateJournal(context.db(),
                    new StateJournalConfig("JDBC", null, 50, 20, 24, 100));
                var fleet = new WorkerFleet(context, planned.anchor(), tracker, completions, journal)) {
            var execution = new CdcStreamExecution(fleet, completions, stores.writes(),
                    intent -> publish(context, stores, planned, intent),
                    (source, fingerprint) -> assertThat(stores.offsets().acknowledgeCommitted(
                            context.stream(), fingerprint)).isEqualTo(planned.expectedEnds()),
                    Duration.ofSeconds(30), Optional.empty(), stores.prepared()::record);
            var anchor = planned.anchor();
            var committed = execution.execute(planned.tasks(), planned.write(), context.stream(), SESSION,
                    context.base(), System.currentTimeMillis(), anchor.ownerId(), anchor.ownerIncarnation(),
                    anchor.fencingToken(), () -> context.observer().exactInventory().orElseThrow());
            fleet.assertCompleted();
            assertThat(committed.fragments()).hasSize(context.profile().expectedFragments());
            assertThat(stores.writes().isCommitted(committed.queryId())).isTrue();
            assertThat(stores.offsets().loadOffsets(context.stream().streamName()))
                    .isEqualTo(planned.expectedEnds());
            long selected = context.table().publishedSnapshot(committed.commitFingerprint()).orElseThrow();
            assertThat(context.table().rows(context.base())).containsExactlyInAnyOrder("1:x:4", "2:x:8");
            assertThat(context.table().rows(selected))
                    .containsExactlyInAnyOrderElementsOf(context.profile().expectedRows());
            assertThat(stores.writes().isDeferredWorkAcknowledged(committed.commitFingerprint())).isTrue();
            assertThat(journal.durableRetirement().orElseThrow().test(anchor)).isTrue();
            assertThat(stores.anchors().isQueryRetired(anchor.executionId())).isTrue();
            assertThat(stores.prepared().observe(anchor.executionId())).isEmpty();
        }
    }

    private static void publish(Context context, Stores stores, Planned planned, WriteCommitEntry intent) {
        assertThat(stores.writes().getEntry(intent.queryId()).orElseThrow().state())
                .isEqualTo(WriteCommitState.PENDING);
        assertThat(stores.prepared().observe(intent.queryId()).stream().map(row -> row.joinedTask().taskId()))
                .containsExactlyElementsOf(planned.tasks().tasks().stream()
                        .map(task -> task.getAttempt().getTaskId()).toList());
        var metadata = context.coordinator().getMetadata(SESSION);
        var publication = metadata.requiresPublicationClaim()
                ? stores.writes().publicationContext(intent, planned.anchor().fencingToken())
                : intent.commitContext();
        metadata.finishDistributedWrite(SESSION, planned.write().outputHandle(), intent.fragments(), publication);
    }

    /** Two independent SDK ownership slots, with an ordinary slower first Worker. */
    private static final class WorkerFleet implements CdcTaskDispatchPort, AutoCloseable {
        private final CountDownLatch thirdDispatched = new CountDownLatch(1);
        private final ArrayBlockingQueue<Integer> freeSlots = new ArrayBlockingQueue<>(2);
        private final AtomicInteger active = new AtomicInteger();
        private final AtomicInteger maxActive = new AtomicInteger();
        private final List<Integer> order = new ArrayList<>();
        private final ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();
        private final ExecutorService executor = Executors.newFixedThreadPool(2);
        private final List<CdcWorkerTaskBackend> backends;
        private final List<CdcTaskDispatchPort> dispatchers;

        private WorkerFleet(Context context, ExecutionAnchor anchor, CoordinatorTaskTracker tracker,
                CdcTaskCompletionRegistry completions, JdbcQueryStateJournal journal) {
            backends = context.workers().stream().map(worker -> backend(
                    worker, context.sources(), context.stream().sourceProperties(), thirdDispatched,
                    context.profile().workerRecords())).toList();
            var validator = new CanonicalTaskReportValidator();
            var routes = new ArrayList<CdcTaskDispatchPort>();
            for (int index = 0; index < backends.size(); index++) {
                int slot = index;
                freeSlots.add(slot);
                routes.add(CdcPreparedWorkerExecutionTest.joinedWorkerDispatch(anchor,
                        new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString()),
                        tracker, completions, validator, journal, backends.get(slot), 30_000, () -> {
                            active.decrementAndGet();
                            freeSlots.add(slot);
                        }));
            }
            dispatchers = List.copyOf(routes);
        }

        @Override
        public void dispatch(TaskRequest task) {
            int ordinal = task.getAttempt().getPartitionId();
            order.add(ordinal);
            int slot = Objects.requireNonNull(freeSlots.poll(), "Independent Worker slot");
            maxActive.accumulateAndGet(active.incrementAndGet(), Math::max);
            executor.execute(() -> {
                try {
                    dispatchers.get(slot).dispatch(task);
                } catch (RuntimeException | Error failure) {
                    failures.add(failure);
                }
            });
            if (ordinal == 3) thirdDispatched.countDown();
        }

        private void assertCompleted() {
            assertThat(failures).isEmpty();
            assertThat(order).containsExactly(0, 2, 3, 1);
            assertThat(maxActive).hasValue(2);
            assertThat(active).hasValue(0);
        }

        @Override
        public void close() {
            thirdDispatched.countDown();
            executor.shutdownNow();
            try {
                executor.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            } finally {
                backends.forEach(CdcWorkerTaskBackend::close);
            }
        }
    }

    private static CdcWorkerTaskBackend backend(ConnectorCatalogHandle worker, CdcSourceRegistry sources,
            Map<String, String> properties, CountDownLatch thirdDispatched, int workerRecords) {
        var resources = new ConcurrentHashMap<String, CatalogResourceResolver.CatalogResources>();
        var resolver = new CatalogResourceResolver() {
            @Override
            public void bindTask(String id, TaskRequest request) {
                var binding = request.getCdcIngest().getWrite();
                var output = binding.getConnector().getOutputHandle();
                var handle = worker.getOutputHandleCodec().deserialize(output.getCodecVersion(),
                        output.getPayload().toByteArray());
                assertThat(ConnectorWriteBindingFactory.create(worker, handle)).isEqualTo(binding);
                assertThat(resources.putIfAbsent(id, new CatalogResources(worker.getPageSinkProvider(), SESSION,
                        handle, output.getWriteColumnNamesList()))).isNull();
            }

            @Override
            public CatalogResources resolve(String id) {
                return Objects.requireNonNull(resources.get(id));
            }

            @Override
            public void releaseTask(String id) {
                assertThat(resources.remove(id)).isNotNull();
            }
        };
        var provider = new ConfiguredCdcWorkerTaskResourcesProvider(sources, CdcRecordConverterRegistry.discover(
                CdcMultiPartitionSdkPublicationFixture.class.getClassLoader()), resolver, ignored -> properties);
        return new CdcWorkerTaskBackend(request -> {
            if (request.getAttempt().getPartitionId() == 0) {
                try {
                    assertThat(thirdDispatched.await(20, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
            return provider.open(request);
        }, new CdcWorkerTaskOptions(workerRecords, Duration.ofMillis(250), Duration.ofSeconds(30)));
    }

    private static Map<String, String> produce(String bootstrap, BatchProfile profile) throws Exception {
        String topic = "cdc-multi-worker-" + UUID.randomUUID();
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "transactional.id", "fixture-" + UUID.randomUUID(),
                "key.serializer", ByteArraySerializer.class.getName(),
                "value.serializer", ByteArraySerializer.class.getName()))) {
            producer.initTransactions();
            producer.beginTransaction();
            for (int id = 3; id <= 6; id++) {
                int partition = id <= 4 ? 0 : id - 4;
                String payload = profile.binaryNumerics() ? floatingFixture(id) : """
                        {"type":"INSERT","database":"raw","table":"events","es":1700000000000,
                         "data":[{"id":%d,"region":"q","value":%d}]}
                        """.formatted(id, id);
                producer.send(new ProducerRecord<>(topic, partition, new byte[]{(byte) id},
                        payload.getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS);
            }
            producer.commitTransaction();
        }
        return profile.shortSourcePolls()
                ? Map.of("bootstrap.servers", bootstrap, "topic", topic, "auto.offset.reset", "earliest",
                        "max.poll.records", "1")
                : Map.of("bootstrap.servers", bootstrap, "topic", topic, "auto.offset.reset", "earliest");
    }
    private static String floatingFixture(int id) throws java.io.IOException {
        String path = "/cdc/canal-worker-floating-" + id + ".json";
        try (var bytes = Objects.requireNonNull(CdcMultiPartitionSdkPublicationFixture.class.getResourceAsStream(path))) {
            return new String(bytes.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
