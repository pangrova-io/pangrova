package org.pangrova.testing.integration.e2e.streaming;

import org.pangrova.server.coordinator.bootstrap.CoordinatorCdcTestDriver;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.task.report.CanonicalTaskReportValidator;
import org.pangrova.coordinator.query.task.write.WriteAllocationIntent;
import org.pangrova.coordinator.streaming.CdcStreamExecution;
import org.pangrova.coordinator.streaming.CdcTaskDispatchPort;
import org.pangrova.coordinator.streaming.CdcTaskCompletionRegistry;
import org.pangrova.coordinator.streaming.CdcTaskPlanner;
import org.pangrova.coordinator.streaming.CdcWriteAuthority;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.query.postgresql.transaction.JdbcCdcPreparedExecutionStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.data.WriteResultDescriptor;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.streaming.api.cdc.CdcDecodedRecord;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.cdc.CdcRangeBatchWriter;
import org.pangrova.streaming.worker.CdcWorkerTaskBackend;
import org.pangrova.streaming.worker.CdcWorkerTaskOptions;
import org.pangrova.streaming.worker.CdcWorkerTaskResources;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import org.pangrova.server.coordinator.bootstrap.enums.CdcVisit;

/** Actual JVM Worker drain and PostgreSQL receipt lifecycle with a local component source/sink. */
class CdcPreparedWorkerExecutionTest extends ContainerTestBase {
    private static final TopicPartitionOffset PARTITION = new TopicPartitionOffset("orders", 0);
    private static final CdcSourceInventory INVENTORY = new CdcSourceInventory("fixture", "local-source",
            List.of(new CdcSourceInventory.PartitionExtent("orders", 0, 0, 2)));

    @Test
    void retainsTheJoinedWorkerBeforePublicationAndRetiresWithTheOriginalGrant(@TempDir Path directory)
            throws Exception {
        verify(MigratedPostgres.create(), directory);
    }

    @Test
    void successorRetiresOnlyAfterOrdinaryCheckpointAcknowledgement(@TempDir Path directory) throws Exception {
        verifyRecovery(MigratedPostgres.create(), directory);
    }

    static void verify(DataSource db, Path directory) throws Exception {
        verify(db, directory, false);
    }

    static void verifyRecovery(DataSource db, Path directory) throws Exception {
        verify(db, directory, true);
    }

    private static void verify(DataSource db, Path directory, boolean recover) throws Exception {
        var stream = new StreamState("stream-" + UUID.randomUUID(), "tenant", "checkpoint-" + UUID.randomUUID(),
                StreamLifecycleState.RUNNING, "fixture.schema.events", "fixture", Map.of("topic", "orders"),
                "fixture", Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT"),
                "creator", "coordinator", 1L, 1, null, 0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
        var offsets = new JdbcStreamOffsetStore(db);
        var writes = new JdbcWriteCommitJournal(db);
        var prepared = new JdbcCdcPreparedExecutionStore(db);
        var anchors = new JdbcExecutionAnchorStore(db);
        assertThat(new JdbcStreamStateStore(db).createState(stream)).isTrue();
        assertThat(offsets.freezeObservedPositions(stream, INVENTORY,
                Map.of(PARTITION, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 2, 0))))
                .isEqualTo(Map.of(PARTITION, 0L));
        var leases = new JdbcDistributedLease(db);
        var leader = leases.tryAcquire("coordinator_leader", "coordinator", Duration.ofMinutes(5)).orElseThrow();
        var anchor = anchors.tryAcquire("cdc-" + UUID.randomUUID(), "coordinator",
                UUID.randomUUID().toString(), Duration.ofMinutes(5)).orElseThrow();
        var attempt = TaskAttemptId.newBuilder().setTaskId(anchor.executionId() + "-task")
                .setQueryOrJobId(anchor.executionId()).setPlanEpoch(1).setControlEpoch(1)
                .setFencingToken(anchor.fencingToken()).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId(anchor.ownerId()).setOwnerIncarnation(anchor.ownerIncarnation())
                        .setFencingToken(anchor.fencingToken())).build();
        var plan = CdcTaskPlanner.plan(stream, new CdcTaskPlanner.SourceOffsets(INVENTORY), writePlan(),
                Map.of(PARTITION, 0L), 2, 2, 1, attempt,
                SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("creator").build(),
                StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1_048_576).setJvmHeapBytes(1_048_576).build(),
                System.currentTimeMillis() + 30_000, "fixture-table", 1);
        assertThat(plan.tasks()).hasSize(1);
        Path staged = directory.resolve("staged");
        Path published = directory.resolve("published");
        var closed = new AtomicBoolean();
        var workerId = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var tracker = new CoordinatorTaskTracker();
        var completions = new CdcTaskCompletionRegistry(tracker);
        var validator = new CanonicalTaskReportValidator();
        try (var taskJournal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 50, 20, 24, 100));
                var backend = new CdcWorkerTaskBackend(request -> resources(staged, closed),
                        new CdcWorkerTaskOptions(10, Duration.ofMillis(1), Duration.ofSeconds(2)))) {
            var publishedIntent = new AtomicReference<WriteCommitEntry>();
            var execution = new CdcStreamExecution(joinedWorkerDispatch(anchor, workerId, tracker, completions,
                    validator, taskJournal, backend, () -> assertThat(closed.get()).isTrue()),
                    completions, writes, intent -> {
                assertThat(writes.getEntry(intent.queryId()).orElseThrow().state()).isEqualTo(WriteCommitState.PENDING);
                assertReceipt(db, intent.queryId(), intent.commitFingerprint());
                try {
                    Files.move(staged, published);
                    publishedIntent.set(intent);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }, (source, fingerprint) -> {
                if (recover) throw new IllegalStateException("fixture interrupted before checkpoint acknowledgement");
                assertThat(offsets.acknowledgeCommitted(stream, fingerprint)).isEqualTo(Map.of(PARTITION, 2L));
            }, Duration.ofSeconds(10), Optional.empty(), prepared::record);
            Supplier<WriteCommitEntry> run = () -> execution.execute(plan, writePlan(), stream, new Session(), 1,
                    System.currentTimeMillis(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                    () -> INVENTORY);
            if (recover) {
                assertThatThrownBy(run::get).hasMessageContaining("fixture interrupted before checkpoint");
            } else {
                assertThat(run.get()).isEqualTo(publishedIntent.get());
            }
            var intent = publishedIntent.get();
            assertThat(intent).isNotNull();
            assertThat(Files.readAllLines(published)).containsExactly("0", "1");
            assertReceipt(db, intent.queryId(), intent.commitFingerprint());
            assertThat(writes.isCommitted(intent.queryId())).isTrue();
            writes.acknowledgeNoDeferredWork(intent.commitFingerprint());
            if (recover) {
                assertThat(anchors.yield(anchor)).isTrue();
                leases.release(leader.leaseKey(), leader.holderId(), leader.epoch());
                recoverPrepared(db, anchors, taskJournal, prepared, offsets, stream, anchor, intent);
            } else {
                assertThat(taskJournal.durableRetirement().orElseThrow().test(anchor)).isTrue();
            }
            assertThat(anchors.isQueryRetired(anchor.executionId())).isTrue();
            try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                    "SELECT count(*) FROM cdc_prepared_worker_execution WHERE execution_id=?")) {
                statement.setString(1, anchor.executionId());
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isZero();
                }
            }
            assertThat(writes.getReceipt(intent.queryId())).isPresent();
            assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(Map.of(PARTITION, 2L));
            assertThat(Files.readAllLines(published)).containsExactly("0", "1");
        }
    }

    static CdcTaskDispatchPort joinedWorkerDispatch(ExecutionAnchor anchor, WorkerExecutionIdentity workerId,
            CoordinatorTaskTracker tracker, CdcTaskCompletionRegistry completions,
            CanonicalTaskReportValidator validator, JdbcQueryStateJournal taskJournal, CdcWorkerTaskBackend backend,
            Runnable afterRelease) {
        return joinedWorkerDispatch(anchor, workerId, tracker, completions, validator, taskJournal, backend,
                5_000, afterRelease);
    }

    static CdcTaskDispatchPort joinedWorkerDispatch(ExecutionAnchor anchor, WorkerExecutionIdentity workerId,
            CoordinatorTaskTracker tracker, CdcTaskCompletionRegistry completions,
            CanonicalTaskReportValidator validator, JdbcQueryStateJournal taskJournal, CdcWorkerTaskBackend backend,
            int waitMillis, Runnable afterRelease) {
        return request -> {
            var issued = request.toBuilder().setAttempt(request.getAttempt().toBuilder()
                    .setWorkerExecutionIdentity(workerId.toProto())).build();
            var submitted = SubmitTaskRequest.from(issued);
            // In-process transport: persist the actual canonical request before entering its real JVM owner.
            // This component does not advertise a Native capability catalogue or qualify remote placement.
            var task = issued.getAttempt();
            tracker.registerTask(task.getQueryOrJobId(), task.getTaskId());
            tracker.registerTaskRequest(task.getTaskId(), submitted);
            tracker.markScheduled(task.getQueryOrJobId(), task.getTaskId());
            var seal = CanonicalTaskAdmissionSeals.create(issued);
            var issuance = new TaskIssuance("127.0.0.1", 8080, anchor.ownerIncarnation(),
                    anchor.fencingToken(), seal.toByteArray(), null, null,
                    new TaskIssuance.DrainIdentity(
                            Sha256Digests.sha256Hex(seal.getAttempt().toByteArray()), false));
            taskJournal.appendTaskIssuancesSync(List.of(new TaskStateEvent(
                    JournalEventContext.create(System.currentTimeMillis(), anchor.ownerId()),
                    task.getQueryOrJobId(), task.getTaskId(), "worker", "SCHEDULED", task.getStageId(),
                    0, issuance)));
            long handle = backend.create(issued);
            backend.start(handle);
            try {
                assertThat(backend.awaitFinished(handle, waitMillis)).isTrue();
                var fragments = backend.getCommitFragments(handle);
                byte[] terminal = backend.release(handle).orElseThrow();
                var report = TaskStatusReport.fromAttempt(issued.getAttempt(), "CDC_INGEST", "worker",
                        "FINISHED", null, null, new WriteResultDescriptor(new byte[0], fragments),
                        1, System.currentTimeMillis(), terminal);
                afterRelease.run();
                assertThat(completions.accept(submitted, report, validator.validate(report, submitted))).isTrue();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            }
        };
    }

    private static void recoverPrepared(DataSource db, JdbcExecutionAnchorStore anchors,
            JdbcQueryStateJournal journal, JdbcCdcPreparedExecutionStore prepared, JdbcStreamOffsetStore offsets,
            StreamState stream, ExecutionAnchor original, WriteCommitEntry intent) {
        recoverPrepared(db, anchors, journal, prepared, offsets, stream, original,
                intent, (ha, claim) -> { });
    }

    static void recoverPrepared(DataSource db, JdbcExecutionAnchorStore anchors,
            JdbcQueryStateJournal journal, JdbcCdcPreparedExecutionStore prepared, JdbcStreamOffsetStore offsets,
            StreamState stream, ExecutionAnchor original, WriteCommitEntry intent,
            BiConsumer<HighAvailabilityCoordinationService, ExecutionAnchor> reconcile) {
        recoverPrepared(db, anchors, journal, prepared, offsets, stream, original, intent,
                new CheckpointOffsets(Map.of(PARTITION, 0L), Map.of(PARTITION, 2L)), reconcile);
    }

    record CheckpointOffsets(Map<TopicPartitionOffset, Long> starts, Map<TopicPartitionOffset, Long> ends) { }

    static void recoverPrepared(DataSource db, JdbcExecutionAnchorStore anchors,
            JdbcQueryStateJournal journal, JdbcCdcPreparedExecutionStore prepared, JdbcStreamOffsetStore offsets,
            StreamState stream, ExecutionAnchor original, WriteCommitEntry intent, CheckpointOffsets checkpoint,
            BiConsumer<HighAvailabilityCoordinationService, ExecutionAnchor> reconcile) {
        assertThat(offsets.loadOffsets(stream.streamName())).isEqualTo(checkpoint.starts());
        try (var authority = new CoordinatorExecutionAuthority(anchors, "successor", UUID.randomUUID().toString(),
                    Duration.ofMinutes(1));
                var ha = new HighAvailabilityCoordinationService(new JdbcDistributedLease(db), anchors)) {
            ha.bindExecutionAuthority(authority);
            ha.start("successor");
            assertThat(ha.isLeader("successor")).isTrue();
            var runtime = CoordinatorCdcTestDriver.preparedRecovery(ha, prepared);
            var first = claim(ha, original.executionId());
            reconcile.accept(ha, first);
            assertThat(runtime.apply(first)).isEqualTo(CdcVisit.DEFERRED);
            assertThat(anchors.isQueryRetired(original.executionId())).isFalse();
            assertThat(prepared.observe(original.executionId())).hasSize(1);

            // The actual replacement stream owner runs the normal checkpoint transaction.
            var replacement = stream.withReacquisition("successor");
            new JdbcStreamStateStore(db).saveStateIfEpoch(replacement, stream.epoch());
            assertThat(offsets.acknowledgeCommitted(replacement, intent.commitFingerprint())).isEqualTo(checkpoint.ends());
            var next = claim(ha, original.executionId());
            var scheduler = Executors.newSingleThreadScheduledExecutor();
            var executor = Executors.newSingleThreadExecutor();
            try (var poll = CoordinatorCdcTestDriver.recoveryDrain(journal, event -> {
                throw new AssertionError("Retained joined Worker must not be dispatched again");
            }, ignored -> {
                throw new AssertionError("CDC must not enter generic SQL retirement");
            }, executor, 25)) {
                poll.installCdcRecovery(runtime);
                poll.start(scheduler);
                poll.track(List.of(next));
                await().atMost(Duration.ofSeconds(5)).until(() -> anchors.isQueryRetired(original.executionId()));
            } finally {
                scheduler.shutdownNow();
                executor.shutdownNow();
            }
        }
    }

    private static ExecutionAnchor claim(HighAvailabilityCoordinationService ha, String id) {
        return ha.claimExpiredExecutions(8).stream().filter(anchor -> id.equals(anchor.executionId()))
                .findFirst().orElseThrow();
    }

    static void assertReceipt(DataSource db, String executionId, String fingerprint) {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT commit_fingerprint,attempt_sha256,compact_receipt FROM cdc_prepared_worker_execution
                WHERE execution_id=?
                """)) {
            statement.setString(1, executionId);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(fingerprint);
                var compact = TaskReport.parseFrom(rows.getBytes(3));
                assertThat(rows.getString(2)).isEqualTo(Sha256Digests.sha256Hex(compact.getAttempt().toByteArray()));
                assertThat(compact.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
                assertThat(compact.getExecutionDrainState()).isEqualTo(
                        ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED);
                assertThat(rows.next()).isFalse();
            }
        } catch (java.sql.SQLException failure) {
            throw new IllegalStateException(failure);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static CdcWorkerTaskResources resources(Path staged, AtomicBoolean closed) {
        var reader = new CdcSourceReader() {
            private boolean delivered;

            @Override public Optional<CdcSourceInventory> exactInventory() { return Optional.of(INVENTORY); }

            @Override public List<SourceRecord> pollBatch(int limit, Duration wait) {
                if (delivered) return List.of();
                delivered = true;
                return List.of(new SourceRecord("orders", 0, 0, null, new byte[]{0}, 0),
                        new SourceRecord("orders", 0, 1, null, new byte[]{1}, 0));
            }

            @Override public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) { }
            @Override public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
                throw new AssertionError("Worker must not commit source offsets");
            }
            @Override public Map<TopicPartitionOffset, Long> endOffsets(Collection<TopicPartitionOffset> partitions) {
                return Map.of(PARTITION, 2L);
            }
            @Override public void close() { closed.set(true); }
        };
        return new CdcWorkerTaskResources() {
            @Override public CdcSourceReader sourceReader() { return reader; }
            @Override public CdcRecordConverter converter() {
                return new CdcRecordConverter() {
                    @Override public String formatId() { return "fixture"; }
                    @Override public CdcDecodedRecord decode(SourceRecord record) {
                        return CdcDecodedRecord.data(List.of(new CdcEnvelope(CdcOperation.INSERT, "events", null,
                                CdcRow.of(Map.of("id", (int) record.value()[0])), Optional.of(Instant.EPOCH),
                                0, Map.of())));
                    }
                };
            }
            @Override public CdcRangeBatchWriter writer() {
                return envelopes -> {
                    try {
                        Files.write(staged, envelopes.stream()
                                .map(envelope -> envelope.after().getString("id")).toList());
                        return List.of(Files.readAllBytes(staged));
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                };
            }
            @Override public void close() { reader.close(); }
        };
    }

    private static CdcWriteAuthority.CdcWritePlan writePlan() {
        var target = new QualifiedTableName("fixture", "schema", "events");
        var declaration = new WriteDeclarationSnapshot(target, "0".repeat(64), "0".repeat(64), false);
        var permission = new DeferredAuthorizationScope.TablePermission(target, Set.of(), Privilege.INSERT,
                AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
        var auth = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(permission), Optional.of(
                        new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
        byte[] payload = {42};
        var binding = WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setTypeUrl("fixture").setCodecVersion(1)
                        .setPayload(ByteString.copyFrom(payload)).setPayloadChecksum(ProtocolChecksums.sha256(payload))
                        .addWriteColumnNames("id"))).build();
        return new CdcWriteAuthority.CdcWritePlan(new ConnectorOutputTableHandle() {
            @Override public String writeMode() { return "INSERT"; }
        }, binding, auth, new WriteAllocationIntent("INSERT", Map.of()));
    }

    private static final class Session implements ConnectorSession {
        @Override public String getUser() { return "creator"; }
        @Override public Optional<String> getCatalog() { return Optional.of("fixture"); }
        @Override public Optional<String> getSchema() { return Optional.of("schema"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
    }
}
