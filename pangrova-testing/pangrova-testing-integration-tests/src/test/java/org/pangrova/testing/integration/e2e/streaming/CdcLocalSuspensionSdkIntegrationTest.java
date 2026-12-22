package org.pangrova.testing.integration.e2e.streaming;

import org.pangrova.server.coordinator.bootstrap.CoordinatorCdcTestDriver;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordinator.query.task.DefaultWriteCommitReconciler;
import org.pangrova.coordinator.query.task.write.WriteCommitRecoveryService;
import org.pangrova.coordinator.streaming.CdcTaskPlanner;
import org.pangrova.coordinator.streaming.CdcWriteAuthority;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.stream.AlterStreamAction;
import org.pangrova.parser.api.ast.statement.stream.AlterStreamStatement;
import org.pangrova.parser.api.ast.statement.stream.CreateStreamStatement;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitQuarantineStore;
import org.pangrova.persistence.streaming.postgresql.JdbcRunningStreamFeed;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.exception.CdcIngestCancelledException;
import org.pangrova.testfixtures.iceberg.IcebergCdcSdkTestTable;
import org.pangrova.testfixtures.tableformat.PaimonCdcSdkTestTable;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.tableformat.CdcSdkTestTable;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Ordinary committed SUSPEND/RESUME with real feed, Kafka, SDK and the existing local journal path. */
@Testcontainers
class CdcLocalSuspensionSdkIntegrationTest extends ContainerTestBase {
    private static final String CATALOG = "lake";
    private static final String TENANT = "tenant";
    private static final String PRINCIPAL = "creator";
    private static final String COORDINATOR = "coordinator";

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.0")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void suspendStopsThePrivateWriterAndResumePublishesTheSameOriginalSource(boolean iceberg, @TempDir Path directory)
            throws Exception {
        verify((PGSimpleDataSource) MigratedPostgres.create(), directory, KAFKA.getBootstrapServers(), iceberg);
    }

    static void verify(PGSimpleDataSource db, Path directory, String kafka, boolean iceberg) throws Exception {
        CdcSdkTestTable table = iceberg
                ? new IcebergCdcSdkTestTable(CATALOG, directory, db.getURL(), db.getUser(),
                        db.getPassword() == null ? "" : db.getPassword())
                : new PaimonCdcSdkTestTable(directory, db.getURL(), db.getUser(),
                        db.getPassword() == null ? "" : db.getPassword());
        long base = table.initialize();
        var descriptor = new CatalogDescriptor(CATALOG, CatalogType.CONNECTOR, table.storageContract().provider(),
                CatalogState.ACTIVE, table.configuration(), "", Set.of(TENANT)).withStorageContract(table.storageContract());
        var catalog = new ConnectorCatalogHandle(descriptor, table.openConnector(CATALOG), table.storageContract());
        try {
            var streaming = CoordinatorCdcTestDriver.streaming(db);
            var properties = CdcKafkaPreparedSdkRecoveryIntegrationTest.produceMerge(kafka);
            String streamName = "suspend_" + UUID.randomUUID().toString().replace("-", "");
            streaming.ddlExecutor().create(new CreateStreamStatement(Identifier.of(streamName), false, "kafka",
                    properties, "canal-json", Identifier.of(CATALOG, "raw", "events"),
                    Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT,UPDATE,DELETE")), TENANT, PRINCIPAL);
            var leases = new JdbcDistributedLease(db);
            var leader = leases.tryAcquire("coordinator_leader", COORDINATOR, Duration.ofMinutes(5)).orElseThrow();
            try (var feed = new JdbcRunningStreamFeed(db.getURL(), db.getUser(), db.getPassword())) {
                feed.start(() -> { });
                feed.setActive(true);
                await().atMost(Duration.ofSeconds(10)).until(() -> feed.snapshot().containsKey(streamName));
                var original = feed.snapshot().get(streamName);
                var context = new Context(db, table, catalog, streaming, feed, base);
                execute(context, original, true);
                streaming.ddlExecutor().alter(new AlterStreamStatement(Identifier.of(streamName),
                        new AlterStreamAction.Resume()), TENANT);
                await().atMost(Duration.ofSeconds(10)).until(() -> feed.snapshot().containsKey(streamName));
                var resumed = feed.snapshot().get(streamName);
                assertThat(resumed.checkpointId()).isEqualTo(original.checkpointId());
                assertThat(resumed.epoch()).isEqualTo(original.epoch() + 2);
                assertThat(CoordinatorCdcTestDriver.sameStreamRevision(original, resumed)).isFalse();
                execute(context, resumed, false);
            } finally {
                leases.release(leader.leaseKey(), leader.holderId(), leader.epoch());
            }
        } finally {
            catalog.shutdown();
        }
    }

    private record Context(PGSimpleDataSource db, CdcSdkTestTable table, ConnectorCatalogHandle catalog,
            CoordinatorCdcTestDriver.StreamingFixture streaming, JdbcRunningStreamFeed feed, long base) { }

    private static void execute(Context context, StreamState stream, boolean suspend) throws Exception {
        var anchors = new JdbcExecutionAnchorStore(context.db());
        var journal = new JdbcWriteCommitJournal(context.db());
        var quarantine = new JdbcWriteCommitQuarantineStore(context.db());
        var recovery = new WriteCommitRecoveryService(journal,
                new DefaultWriteCommitReconciler(journal, name -> CATALOG.equals(name) ? context.catalog() : null),
                quarantine);
        var offsets = context.streaming().offsetStore();
        try (var reader = context.streaming().sourceRegistry().open(stream)) {
            var inventory = reader.exactInventory().orElseThrow();
            var starts = offsets.freezeObservedPositions(stream, inventory,
                    suspend ? reader.initialPositions(reader.partitions()) : Map.of());
            var observed = new CdcTaskPlanner.SourceOffsets(inventory);
            var ends = observed.endOffsets();
            var session = CoordinatorCdcTestDriver.sessionFor(stream);
            var write = allocate(context, stream, session);
            var anchor = anchors.tryAcquire("cdc-" + UUID.randomUUID(), COORDINATOR,
                    UUID.randomUUID().toString(), Duration.ofMinutes(5)).orElseThrow();
            var plan = plan(stream, anchor, observed, starts, write, context.base());
            var trace = new CdcOrderedStagingTrace();
            var deliveries = new AtomicInteger();
            try (var authority = new CoordinatorExecutionAuthority(anchors, anchor.ownerId(),
                    anchor.ownerIncarnation(), Duration.ofMinutes(5))) {
                var executor = CoordinatorCdcTestDriver.localExecution(journal, authority, recovery, quarantine,
                        context.streaming().converterRegistry());
                var completed = new AtomicReference<String>();
                Runnable run = () -> executor.execute(stream, trace.observeCatalog(context.catalog()), session,
                        trace.observeSource(reader, () -> {
                            if (suspend && deliveries.incrementAndGet() == 2) suspend(context, stream);
                        }), write, plan, anchor,
                        () -> !CoordinatorCdcTestDriver.sameStreamRevision(stream,
                                context.feed().snapshot().get(stream.streamName())),
                        () -> assertThat(context.streaming().stateStore().loadState(stream.streamName()))
                                .hasValueSatisfying(state -> assertThat(
                                        CoordinatorCdcTestDriver.sameStreamRevision(stream, state)).isTrue()),
                        intent -> {
                            assertThat(suspend).isFalse();
                            assertThat(journal.getEntry(intent.queryId()).orElseThrow().state())
                                    .isEqualTo(WriteCommitState.PENDING);
                            var metadata = context.catalog().getMetadata(session);
                            metadata.finishDistributedWrite(session, write.outputHandle(), intent.fragments(),
                                    metadata.requiresPublicationClaim()
                                            ? journal.publicationContext(intent, anchor.fencingToken())
                                            : intent.commitContext());
                            completed.set(intent.commitFingerprint());
                        }, (source, fingerprint) -> assertThat(offsets.acknowledgeCommitted(stream, fingerprint))
                                .isEqualTo(ends), Optional.empty());
                if (suspend) {
                    assertThatThrownBy(run::run).isInstanceOf(CdcIngestCancelledException.class);
                    trace.assertOrderedCompletion(List.of("open", "poll", "UPDATE_BEFORE", "UPDATE_AFTER",
                            "poll", "abort", "close"));
                    assertThat(journal.getEntry(anchor.executionId())).isEmpty();
                    assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(starts);
                    assertThat(context.table().latestSnapshot()).isEqualTo(context.base());
                    assertThat(context.table().rows(context.base())).containsExactlyInAnyOrder("1:x:4", "2:x:8");
                    authority.release(anchor);
                    return;
                }
                run.run();
                trace.assertOrderedCompletion(List.of("open", "poll", "UPDATE_BEFORE", "UPDATE_AFTER", "poll",
                        "DELETE", "finish", "close"));
                var receipt = journal.getReceipt(anchor.executionId()).orElseThrow();
                assertThat(receipt.commitFingerprint()).isEqualTo(completed.get());
                assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(ends);
                long snapshot = context.table().publishedSnapshot(completed.get()).orElseThrow();
                assertThat(context.table().rows(context.base())).containsExactlyInAnyOrder("1:x:4", "2:x:8");
                assertThat(context.table().rows(snapshot)).containsExactly("1:q:9");
                assertThat(journal.isDeferredWorkAcknowledged(completed.get())).isTrue();
                CoordinatorCdcTestDriver.retireLocalCompletion(anchor, authority);
                assertThat(anchors.isQueryRetired(anchor.executionId())).isTrue();
            }
        }
    }

    private static void suspend(Context context, StreamState state) {
        context.streaming().ddlExecutor().alter(new AlterStreamStatement(Identifier.of(state.streamName()),
                new AlterStreamAction.Suspend()), TENANT);
        await().atMost(Duration.ofSeconds(10)).until(() -> !context.feed().snapshot().containsKey(state.streamName()));
    }

    private static CdcWriteAuthority.CdcWritePlan allocate(Context context, StreamState stream,
            ConnectorSession session) {
        return CdcWriteAuthority.allocate(stream, context.catalog(),
                context.catalog().getMetadata(session), session, request -> {
            assertThat(request.requiredWritePrivileges()).containsExactlyInAnyOrder(
                    Privilege.INSERT, Privilege.UPDATE, Privilege.DELETE);
            var permissions = request.requiredWritePrivileges().stream().map(operation ->
                    new DeferredAuthorizationScope.TablePermission(request.table(), Set.of(), operation,
                            AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())).toList();
            return DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(permissions,
                    Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(request.compiledDeclaration(), List.of()))));
        });
    }

    private static CdcTaskPlanner.CdcTaskPlan plan(StreamState stream, ExecutionAnchor anchor,
            CdcTaskPlanner.SourceOffsets observed,
            Map<org.pangrova.streaming.api.checkpoint.TopicPartitionOffset, Long> starts,
            CdcWriteAuthority.CdcWritePlan write, long base) {
        var attempt = TaskAttemptId.newBuilder().setTaskId(anchor.executionId() + "-task")
                .setQueryOrJobId(anchor.executionId()).setPlanEpoch(1).setControlEpoch(1)
                .setFencingToken(anchor.fencingToken()).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(anchor.ownerId()).setOwnerIncarnation(anchor.ownerIncarnation())
                        .setFencingToken(anchor.fencingToken())).build();
        return CdcTaskPlanner.plan(stream, observed, write, starts, 3, 3, 1, attempt,
                SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal(PRINCIPAL).build(),
                StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1_048_576).setJvmHeapBytes(128L * 1024 * 1024).build(),
                System.currentTimeMillis() + 60_000, write.outputHandle().tableIdentity().orElseThrow()
                        .formatTableUuid(), base);
    }
}
