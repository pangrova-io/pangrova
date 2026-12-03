package org.pangrova.testing.integration.e2e.streaming;

import org.pangrova.streaming.api.enums.CdcWatermarkState;
import com.google.protobuf.ByteString;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.connector.iceberg.write.IcebergPageSinkProvider;
import org.pangrova.coordinator.query.task.report.CanonicalTaskReportValidator;
import org.pangrova.coordinator.query.task.write.WriteAllocationIntent;
import org.pangrova.coordinator.streaming.CdcStreamExecution;
import org.pangrova.coordinator.streaming.CdcTaskCompletionRegistry;
import org.pangrova.coordinator.streaming.CdcTaskPlanner;
import org.pangrova.coordinator.streaming.CdcWriteAuthority;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.data.WriteResultDescriptor;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.watermark.CdcWatermarkSnapshot;
import org.pangrova.streaming.cdc.BoundCdcPageSinkWriter;
import org.pangrova.streaming.cdc.CdcRangeBatchWriter;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.streaming.worker.CdcWorkerTaskBackend;
import org.pangrova.streaming.worker.CdcWorkerTaskOptions;
import org.pangrova.streaming.worker.CdcWorkerTaskResources;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Kafka + Worker-JVM terminal wire + official Iceberg Parquet + durable PostgreSQL acknowledgement. */
@Testcontainers
class CdcWorkerEventTimePublicationIntegrationTest extends ContainerTestBase {
    private static final String TENANT = "cdc-worker-time";
    private static final String OWNER = "cdc-maintenance";
    private static final String CATALOG = "lake";
    private static final QualifiedTableName TARGET = new QualifiedTableName(CATALOG, "raw", "events");
    private static final SchemaTableName TABLE = new SchemaTableName("raw", "events");
    private static final long TIME = 1_700_000_000_000L;
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "creator"; }
        @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
        @Override public Optional<String> getSchema() { return Optional.of("raw"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", TENANT); }
    };

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    enum PolicyMode { MISSING_TIME, LATE_TIME, UNENROLLED }

    @ParameterizedTest
    @EnumSource(PolicyMode.class)
    void workerReceiptsApplyOnlyAcceptedOriginalProgress(PolicyMode mode, @TempDir Path warehouse) throws Exception {
        verify(KAFKA.getBootstrapServers(), (PGSimpleDataSource) MigratedPostgres.create(), warehouse, mode);
    }

    /** Shared with the direct local official broker/PostgreSQL process fixture, without Docker or a mock source. */
    static void verify(String bootstrap, PGSimpleDataSource db, Path warehouse, PolicyMode mode) throws Exception {
        String name = "worker-cdc-" + UUID.randomUUID();
        try (var catalog = catalog(db, warehouse, name);
             var workerCatalog = catalog(db, warehouse, name);
             var admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
             var producer = new KafkaProducer<byte[], byte[]>(Map.of("bootstrap.servers", bootstrap,
                     "key.serializer", ByteArraySerializer.class.getName(),
                     "value.serializer", ByteArraySerializer.class.getName()))) {
            catalog.createNamespace(Namespace.of("raw"));
            var table = catalog.createTable(TableIdentifier.of("raw", "events"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            String topic = "event-time-" + UUID.randomUUID();
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1))).all().get(30, TimeUnit.SECONDS);
            var stream = stream(bootstrap, topic);
            var states = new JdbcStreamStateStore(db);
            var offsets = new JdbcStreamOffsetStore(db);
            var journal = new JdbcWriteCommitJournal(db);
            var sources = CdcSourceRegistry.discover(CdcWorkerEventTimePublicationIntegrationTest.class.getClassLoader());
            assertThat(states.createState(stream)).isTrue();
            assertThat(new JdbcDistributedLease(db).tryAcquire("coordinator_leader", OWNER, Duration.ofMinutes(15)))
                    .isPresent();
            var fixture = new Fixture(db, new IcebergMetadata(catalog, CATALOG), new IcebergPageSinkProvider(workerCatalog),
                    states, offsets, journal, new JdbcExecutionAnchorStore(db), sources, topic, table);
            var enrollment = fixture.freeze(stream, mode);
            runAcceptedBatches(fixture, producer, stream, enrollment, mode);
        }
    }

    private static void runAcceptedBatches(Fixture f, KafkaProducer<byte[], byte[]> producer, StreamState stream,
            Optional<CdcWatermarkPolicy> enrollment, PolicyMode mode) throws Exception {
        send(producer, f.topic(), 0, 1, TIME + 10_000L);
        var first = f.execute(stream, enrollment, false);
        assertThat(first.cdcSource().eventTimeEvidence().orElseThrow().ranges()).singleElement()
                .satisfies(range -> assertThat(range.latest()).contains(Instant.ofEpochMilli(TIME + 10_000L)));
        assertThat(f.offsets().loadOffsets(stream.streamName())).isEqualTo(f.positions(1, 0));
        assertThat(f.offsets().watermarkSnapshot(stream).flatMap(CdcWatermarkSnapshot::currentFrontier)).isEmpty();

        send(producer, f.topic(), 0, 2, TIME + 30_000L);
        send(producer, f.topic(), 1, 3, TIME + 20_000L);
        assertThatThrownBy(() -> f.execute(stream, enrollment, true)).hasMessageContaining("fixture lost ACK");
        var saved = f.journal().findCdcCheckpoint(TENANT, stream.streamName(), stream.checkpointId()).orElseThrow();
        assertThat(saved.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(saved.cdcSource().eventTimeEvidence().orElseThrow().ranges()).hasSize(2);
        assertThat(f.offsets().loadOffsets(stream.streamName())).isEqualTo(f.positions(1, 0));
        assertThat(f.offsets().watermarkSnapshot(stream).flatMap(CdcWatermarkSnapshot::currentFrontier)).isEmpty();
        f.table().refresh();
        long published = f.table().currentSnapshot().snapshotId();
        assertThat(read(f.table())).containsExactlyInAnyOrder(1L, 2L, 3L);

        f.journal().acknowledgeNoDeferredWork(saved.commitFingerprint());
        f.journal().purge(saved.queryId());
        var replacement = stream.withReacquisition("replacement-maintenance");
        f.states().saveStateIfEpoch(replacement, stream.epoch());
        var reopened = new JdbcStreamOffsetStore(f.db());
        assertThat(reopened.acknowledgeCommitted(replacement, saved.commitFingerprint())).isEqualTo(f.positions(2, 1));
        assertThat(reopened.acknowledgeCommitted(replacement, saved.commitFingerprint())).isEqualTo(f.positions(2, 1));
        assertThat(f.journal().getReceipt(saved.queryId()).orElseThrow().cdcSource()).isEqualTo(saved.cdcSource());
        f.table().refresh();
        assertThat(f.table().currentSnapshot().snapshotId()).isEqualTo(published);
        var frontier = Instant.ofEpochMilli(TIME + 15_000L);
        if (enrollment.isPresent()) {
            assertThat(reopened.watermarkSnapshot(replacement).orElseThrow().currentFrontier()).contains(frontier);
        } else {
            assertThat(reopened.watermarkSnapshot(replacement)).isEmpty();
        }

        // Control-only range stages a real typed empty fragment. A different partition has one data event.
        producer.send(new ProducerRecord<>(f.topic(), 0, new byte[]{1}, null)).get(30, TimeUnit.SECONDS);
        send(producer, f.topic(), 1, 4, mode == PolicyMode.LATE_TIME ? TIME + 1L : null);
        var third = f.execute(replacement, enrollment, false);
        var evidence = third.cdcSource().eventTimeEvidence().orElseThrow().ranges();
        assertThat(evidence).hasSize(2);
        assertThat(evidence.get(0).controlRecords()).isOne();
        assertThat(evidence.get(0).decodedEnvelopes()).isZero();
        assertThat(evidence.get(0).earliest()).isEmpty();
        assertThat(evidence.get(1).missingEventTimes()).isEqualTo(mode == PolicyMode.LATE_TIME ? 0 : 1);
        assertThat(reopened.loadOffsets(replacement.streamName())).isEqualTo(f.positions(3, 2));
        if (enrollment.isPresent()) {
            var status = reopened.watermarkSnapshot(replacement).orElseThrow();
            assertThat(status.currentFrontier()).isEmpty();
            assertThat(status.historicalFrontier()).contains(frontier);
            assertThat(status.state()).isEqualTo(mode == PolicyMode.LATE_TIME
                    ? CdcWatermarkState.BLOCKED_LATE : CdcWatermarkState.BLOCKED_UNKNOWN);
        } else {
            assertThat(reopened.watermarkSnapshot(replacement)).isEmpty();
        }
        assertThat(read(f.table())).containsExactlyInAnyOrder(1L, 2L, 3L, 4L);

        producer.send(new ProducerRecord<>(f.topic(), 0, new byte[]{1},
                "not a CDC record".getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS);
        assertThatThrownBy(() -> f.execute(replacement, Optional.empty(), false)).hasMessageContaining("state=FAILED");
        assertThat(reopened.loadOffsets(replacement.streamName())).isEqualTo(f.positions(3, 2));
        assertThat(read(f.table())).containsExactlyInAnyOrder(1L, 2L, 3L, 4L);
        assertThat(f.journal().findCdcCheckpoint(TENANT, replacement.streamName(), replacement.checkpointId())
                .orElseThrow().commitFingerprint()).isEqualTo(third.commitFingerprint());
    }

    private static void send(KafkaProducer<byte[], byte[]> producer, String topic, int partition, long id, Long time)
            throws Exception {
        String source = time == null ? "" : ",\"source\":{\"ts_ms\":" + time + "}";
        String payload = "{\"op\":\"c\",\"after\":{\"id\":" + id + "}" + source + "}";
        producer.send(new ProducerRecord<>(topic, partition, null, payload.getBytes(StandardCharsets.UTF_8)))
                .get(30, TimeUnit.SECONDS);
    }

    private static StreamState stream(String bootstrap, String topic) {
        return new StreamState(topic, TENANT, UUID.randomUUID().toString(), StreamLifecycleState.RUNNING,
                TARGET.toString(), "kafka", Map.of("bootstrap.servers", bootstrap, "topic", topic,
                        "auto.offset.reset", "earliest"), "debezium-json",
                Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT"), SESSION.getUser(), OWNER,
                1L, 1, null, 0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
    }

    private static JdbcCatalog catalog(PGSimpleDataSource db, Path warehouse, String name) {
        var conf = new Configuration();
        conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        conf.setBoolean("fs.file.impl.disable.cache", true);
        return (JdbcCatalog) CatalogUtil.buildIcebergCatalog(name, Map.of("type", "jdbc", "uri", db.getURL(),
                "warehouse", warehouse.toString(), "jdbc.user", db.getUser(),
                "jdbc.password", db.getPassword() == null ? "" : db.getPassword(), "jdbc.schema-version", "V1"), conf);
    }

    private static List<Long> read(Table table) throws IOException {
        table.refresh();
        var result = new ArrayList<Long>();
        try (var tasks = table.newScan().planFiles()) {
            for (var task : tasks) {
                try (CloseableIterable<Record> rows = Parquet.read(table.io().newInputFile(task.file().path().toString()))
                        .project(SCHEMA).createReaderFunc(file -> GenericParquetReaders.buildReader(SCHEMA, file))
                        .build()) {
                    rows.forEach(row -> result.add(((Number) row.get(0)).longValue()));
                }
            }
        }
        return result;
    }

    private record Fixture(PGSimpleDataSource db, IcebergMetadata metadata, IcebergPageSinkProvider sinks, JdbcStreamStateStore states,
            JdbcStreamOffsetStore offsets, JdbcWriteCommitJournal journal, JdbcExecutionAnchorStore anchors,
            CdcSourceRegistry sources, String topic, Table table) {

        Map<TopicPartitionOffset, Long> positions(long first, long second) {
            return Map.of(new TopicPartitionOffset(topic, 0), first, new TopicPartitionOffset(topic, 1), second);
        }

        Optional<CdcWatermarkPolicy> freeze(StreamState stream, PolicyMode mode) {
            try (var reader = sources.open(stream)) {
                var inventory = reader.exactInventory().orElseThrow();
                var initial = reader.initialPositions(Set.copyOf(reader.partitions()));
                assertThat(offsets.freezeObservedPositions(stream, inventory, initial)).isEqualTo(positions(0, 0));
                if (mode == PolicyMode.UNENROLLED) return Optional.empty();
                var policy = new CdcWatermarkPolicy(UUID.randomUUID(), Duration.ofSeconds(5), inventory);
                offsets.enrollWatermarkPolicy(stream, policy);
                return Optional.of(policy);
            }
        }

        WriteCommitEntry execute(StreamState stream, Optional<CdcWatermarkPolicy> enrollment, boolean lostAck) {
            var anchor = anchors.tryAcquire("worker-cdc-" + UUID.randomUUID(), OWNER, UUID.randomUUID().toString(),
                    Duration.ofMinutes(15)).orElseThrow();
            var plan = writePlan();
            var output = (IcebergOutputTableHandle) plan.outputHandle();
            try (var reader = sources.open(stream);
                 var workers = new Workers(this, stream)) {
                var tasks = CdcTaskPlanner.plan(stream, CdcTaskPlanner.SourceOffsets.observe(reader), plan,
                        offsets.loadOffsets(stream.streamName()), 100, 100, 1, attempt(anchor),
                        SecurityContext.newBuilder().setTenantId(TENANT).setPrincipal(SESSION.getUser()).build(),
                        StageResourceGrant.newBuilder().setGrantId("cdc-grant").setCpuSlots(1)
                                .setNativeMemoryBytes(1_048_576L).setJvmHeapBytes(1_048_576L).build(),
                        System.currentTimeMillis() + 90_000L, output.tableUuid(), output.baseSnapshotId());
                var execution = new CdcStreamExecution(workers::dispatch, workers.completions, journal,
                        intent -> metadata.finishDistributedWrite(SESSION, output, intent.fragments(), intent.commitContext()),
                        (source, fingerprint) -> {
                            if (lostAck) throw new IllegalStateException("fixture lost ACK");
                            offsets.acknowledgeCommitted(stream, fingerprint);
                        }, Duration.ofSeconds(45), enrollment);
                return execution.execute(tasks, plan, stream, SESSION, output.baseSnapshotId(),
                        System.currentTimeMillis(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                        () -> reader.exactInventory().orElseThrow());
            }
        }

        private CdcWriteAuthority.CdcWritePlan writePlan() {
            var handle = metadata.getTableHandle(SESSION, TABLE);
            var declaration = metadata.getTableMetadata(SESSION, handle);
            var definitions = GeneratedColumnMetadataCodec.decode(declaration.properties());
            var snapshot = WriteDeclarationSnapshot.capture(TARGET, declaration, definitions.toByteArray(), false);
            var permission = new DeferredAuthorizationScope.TablePermission(TARGET, Set.of(),
                    org.pangrova.security.api.enums.Privilege.INSERT, AuthorizedReadMode.NONE,
                    DeferredAuthorizationScope.PolicySnapshot.empty());
            var authorization = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                    List.of(permission), Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(snapshot, List.of()))));
            var output = (IcebergOutputTableHandle) metadata.beginInsert(SESSION, handle);
            var codec = new IcebergOutputHandleCodec();
            byte[] bytes = codec.serialize(output);
            var binding = WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                    .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setTypeUrl(codec.typeUrl())
                            .setCodecVersion(codec.codecVersion()).setPayload(ByteString.copyFrom(bytes))
                            .setPayloadChecksum(ProtocolChecksums.sha256(bytes)).addWriteColumnNames("id"))).build();
            return new CdcWriteAuthority.CdcWritePlan(output, binding, authorization,
                    new WriteAllocationIntent("INSERT", Map.of()));
        }
    }

    private static TaskAttemptId attempt(ExecutionAnchor anchor) {
        return TaskAttemptId.newBuilder().setQueryOrJobId(anchor.executionId()).setTaskId(anchor.executionId() + "-task")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(anchor.fencingToken())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(anchor.ownerId())
                        .setOwnerIncarnation(anchor.ownerIncarnation()).setFencingToken(anchor.fencingToken())).build();
    }

    private static final class Workers implements AutoCloseable {
        private final CoordinatorTaskTracker tracker = new CoordinatorTaskTracker();
        private final CdcTaskCompletionRegistry completions = new CdcTaskCompletionRegistry(tracker);
        private final CanonicalTaskReportValidator validator = new CanonicalTaskReportValidator();
        private final List<CdcWorkerTaskBackend> workers;
        private final List<WorkerExecutionIdentity> identities = List.of(identity(), identity());
        private final AtomicInteger next = new AtomicInteger();

        Workers(Fixture fixture, StreamState stream) {
            workers = List.of(backend(fixture, stream), backend(fixture, stream));
        }

        private static WorkerExecutionIdentity identity() {
            return new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        }

        private static CdcWorkerTaskBackend backend(Fixture f, StreamState stream) {
            return new CdcWorkerTaskBackend(request -> {
                var converter = CdcRecordConverterRegistry.discover(
                        CdcWorkerEventTimePublicationIntegrationTest.class.getClassLoader()).get(stream.sourceFormat());
                var wire = request.getCdcIngest().getWrite().getConnector().getOutputHandle();
                var output = new IcebergOutputHandleCodec().deserialize(wire.getCodecVersion(), wire.getPayload().toByteArray());
                var writer = new BoundCdcPageSinkWriter(f.sinks(), SESSION, output);
                var reader = f.sources().open(stream);
                return new CdcWorkerTaskResources() {
                    @Override public CdcSourceReader sourceReader() { return reader; }
                    @Override public org.pangrova.streaming.api.cdc.CdcRecordConverter converter() { return converter; }
                    @Override public CdcRangeBatchWriter writer() { return writer; }
                    @Override public void close() { reader.close(); }
                };
            }, new CdcWorkerTaskOptions(10, Duration.ofMillis(250), Duration.ofSeconds(20)));
        }

        private void dispatch(TaskRequest planned) {
            int index = next.getAndIncrement() % workers.size();
            var issued = planned.toBuilder().setAttempt(planned.getAttempt().toBuilder()
                    .setWorkerExecutionIdentity(identities.get(index).toProto())).build();
            var attempt = issued.getAttempt();
            var submitted = SubmitTaskRequest.from(issued);
            tracker.registerTask(attempt.getQueryOrJobId(), attempt.getTaskId());
            tracker.registerTaskRequest(attempt.getTaskId(), submitted);
            tracker.markScheduled(attempt.getQueryOrJobId(), attempt.getTaskId());
            var backend = workers.get(index);
            long handle = backend.create(issued);
            try {
                backend.start(handle);
                assertThat(backend.awaitFinished(handle, 40_000)).isTrue();
                var terminal = TaskReport.parseFrom(backend.getTaskStatus(handle));
                var write = terminal.getState() == TaskState.TASK_STATE_FINISHED
                        ? new WriteResultDescriptor(List.of(), 0, 0, new byte[0], backend.getCommitFragments(handle)) : null;
                byte[] raw = backend.release(handle).orElseThrow();
                var report = TaskStatusReport.fromAttempt(attempt, "CDC_INGEST", "worker-" + index,
                        terminal.getState().name().substring("TASK_STATE_".length()), null,
                        terminal.hasError() ? new org.pangrova.common.client.error.ErrorDetail(
                                terminal.getError().getCode(), terminal.getError().getErrorClass().name(),
                                terminal.getError().getMessage()) : null,
                        write, 1, System.currentTimeMillis(), raw);
                var delivered = TaskStatusWire.decode(TaskStatusWire.encode(report));
                assertThat(delivered.canonicalTaskReport()).isEqualTo(raw);
                assertThat(completions.accept(submitted, delivered, validator.validate(delivered, submitted))).isTrue();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException(failure);
            }
        }

        @Override public void close() { workers.forEach(CdcWorkerTaskBackend::close); }
    }
}
