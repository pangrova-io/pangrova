package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceInventory.PartitionExtent;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.common.exception.StreamQuotaExceededException;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange;
import org.pangrova.coordinator.testinfra.CoordinatorWriteReceiptFixtures;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.stream.AlterStreamAction;
import org.pangrova.parser.api.ast.statement.stream.AlterStreamStatement;
import org.pangrova.parser.api.ast.statement.stream.CreateStreamStatement;
import org.pangrova.parser.api.ast.statement.stream.DropStreamStatement;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.streaming.coordinator.StreamDdlContext;
import org.pangrova.streaming.coordinator.StreamDdlExecutor;
import org.pangrova.testing.testkit.ContainerTestBase;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamDdlLifecycleIntegrationTest extends ContainerTestBase {
    private DataSource dataSource;
    private JdbcStreamStateStore states;
    private StreamState state;

    @BeforeEach
    void setUp() throws Exception {
        dataSource = SharedPostgresContainer.migratedDataSource("stream_ddl_lifecycle");
        states = new JdbcStreamStateStore(dataSource);
        state = StreamState.builder().sourceProvider("kafka").streamName("orders-stream").tenantId("tenant")
                .lifecycleState(StreamLifecycleState.RUNNING).targetTable("catalog.db.orders")
                .sourceProperties(Map.of()).sourceFormat("debezium-json").creatorIdentity("creator")
                .createdAt(Instant.EPOCH).updatedAt(Instant.EPOCH).build();
        assertThat(states.createState(state)).isTrue();
    }

    @Test
    void invalidSourcesAndFormatsAreRejectedBeforePersistence() {
        var ddl = ddl();
        var invalidFormat = new CreateStreamStatement(Identifier.of("unsupported"), false, "kafka",
                Map.of("bootstrap.servers", "unused:9092", "topic", "orders"), "debezium-avro",
                Identifier.of("orders"), Map.of());
        assertThatThrownBy(() -> ddl.create(invalidFormat, "tenant", "user"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("debezium-avro");
        var unknownSource = new CreateStreamStatement(Identifier.of("unsupported"), false, "audit_feed",
                Map.of("channel", "orders"), "debezium-json", Identifier.of("orders"), Map.of());
        assertThatThrownBy(() -> ddl.create(unknownSource, "tenant", "user"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("audit_feed");
        var invalidKafka = new CreateStreamStatement(Identifier.of("unsupported"), false, "kafka",
                Map.of("topic", "orders"), "debezium-json", Identifier.of("orders"), Map.of());
        assertThatThrownBy(() -> ddl.create(invalidKafka, "tenant", "user"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("bootstrap.servers");
        assertThat(states.loadState("unsupported")).isEmpty();
    }

    @Test
    void suspendRejectsOffsetAcknowledgementFromTheSupersededRevision() {
        var offsets = new JdbcStreamOffsetStore(dataSource);
        CoordinatorWriteReceiptFixtures.initializeFixtureSource(dataSource, state,
                new PartitionExtent("orders", 0, 0, 1));
        String receipt = CoordinatorWriteReceiptFixtures.committedCdc(dataSource, state,
                List.of(new OffsetRange("orders", 0, 0, 1)));
        ddl().alter(new AlterStreamStatement(Identifier.of(state.streamName()),
                new AlterStreamAction.Suspend()), state.tenantId());
        var suspended = states.loadState(state.streamName()).orElseThrow();
        assertThat(suspended.lifecycleState()).isEqualTo(StreamLifecycleState.SUSPENDED);
        assertThat(suspended.epoch()).isEqualTo(state.epoch() + 1);
        assertThatThrownBy(() -> offsets.acknowledgeCommitted(state, receipt))
                .isInstanceOf(StaleEpochException.class);
    }

    @Test
    void dropCascadesOffsetsAndRejectsAnAcknowledgementAfterRecreation() {
        var offsets = new JdbcStreamOffsetStore(dataSource);
        var partition = new TopicPartitionOffset("orders", 0);
        CoordinatorWriteReceiptFixtures.initializeFixtureSource(dataSource, state,
                new PartitionExtent("orders", 0, 0, 42));
        String original = CoordinatorWriteReceiptFixtures.committedCdc(dataSource, state,
                List.of(new OffsetRange("orders", 0, 0, 42)));
        offsets.acknowledgeCommitted(state, original);

        ddl().drop(new DropStreamStatement(Identifier.of(state.streamName()), false), state.tenantId());
        assertThat(states.loadState(state.streamName())).isEmpty();
        assertThat(offsets.loadOffsets(state.streamName())).isEmpty();

        var replacement = state.toBuilder().checkpointId("stream:replacement").build();
        assertThat(states.createState(replacement)).isTrue();
        assertThatThrownBy(() -> offsets.acknowledgeCommitted(state, original))
                .isInstanceOf(StaleEpochException.class);
        CoordinatorWriteReceiptFixtures.initializeFixtureSource(dataSource, replacement,
                new PartitionExtent("orders", 0, 0, 1));
        String next = CoordinatorWriteReceiptFixtures.committedCdc(dataSource, replacement,
                List.of(new OffsetRange("orders", 0, 0, 1)));
        offsets.acknowledgeCommitted(replacement, next);
        assertThat(offsets.loadOffsets(state.streamName())).containsExactlyEntriesOf(Map.of(partition, 1L));
    }

    @Test
    void configurationChangeFencesOldCallbacksAndPreservesCheckpointIdentity() {
        ddl().alter(new AlterStreamStatement(Identifier.of(state.streamName()),
                new AlterStreamAction.SetProperties(Map.of("batch_size", "5"))), state.tenantId());
        var updated = states.loadState(state.streamName()).orElseThrow();
        assertThat(updated.streamProperties()).containsEntry("batch_size", "5");
        assertThat(updated.epoch()).isEqualTo(state.epoch() + 1);
        assertThat(updated.checkpointId()).isEqualTo(state.checkpointId());
        assertThatThrownBy(() -> states.saveState(state.withError("old failure")))
                .isInstanceOf(StaleEpochException.class);
    }

    @Test
    void batchSizeIsValidatedBeforeCreateSetAndResumeWithoutChangingTheCheckpoint() {
        var ddl = ddl();
        String tenant = state.tenantId();
        for (String invalid : List.of("0", "-1", "1001", "1.5", "wrong", "999999999999999999999")) {
            var settings = Map.of("batch_size", invalid);
            assertThatThrownBy(() -> ddl.create(create("invalid-batch", false, settings), tenant, "creator"))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("batch_size");
            assertThat(states.loadState("invalid-batch")).isEmpty();
            assertThatThrownBy(() -> ddl.alter(alter(state.streamName(), new AlterStreamAction.SetProperties(settings)),
                    tenant)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("batch_size");
            assertThat(states.loadState(state.streamName())).contains(state);
        }
        ddl.create(create("bounded-batch", false, Map.of("batch_size", "3")), tenant, "creator");
        var original = states.loadState("bounded-batch").orElseThrow();
        assertThat(original.batchOffsetsPerPartition()).isEqualTo(3);
        ddl.alter(alter("bounded-batch", new AlterStreamAction.SetProperties(Map.of("batch_size", "1"))), tenant);
        var changed = states.loadState("bounded-batch").orElseThrow();
        assertThat(changed.batchOffsetsPerPartition()).isOne();
        assertThat(changed.checkpointId()).isEqualTo(original.checkpointId());
        assertThat(changed.epoch()).isEqualTo(original.epoch() + 1);

        var legacy = state.toBuilder().streamName("old-invalid").checkpointId("old-invalid-checkpoint")
                .lifecycleState(StreamLifecycleState.SUSPENDED).streamProperties(Map.of("batch_size", "10000")).build();
        assertThat(states.createState(legacy)).isTrue();
        assertThatThrownBy(() -> ddl.alter(alter("old-invalid", new AlterStreamAction.Resume()), tenant))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("batch_size");
        assertThat(states.loadState("old-invalid")).contains(legacy);
        ddl.alter(alter("old-invalid", new AlterStreamAction.SetProperties(Map.of("batch_size", "1000"))), tenant);
        ddl.alter(alter("old-invalid", new AlterStreamAction.Resume()), tenant);
        var repaired = states.loadState("old-invalid").orElseThrow();
        assertThat(repaired.lifecycleState()).isEqualTo(StreamLifecycleState.RUNNING);
        assertThat(repaired.batchOffsetsPerPartition()).isEqualTo(1_000);
        assertThat(repaired.checkpointId()).isEqualTo(legacy.checkpointId());
    }

    @Test
    void activeCapacityIsSharedByCreateAndResumeWithoutChangingExistingDefinitions() {
        var bounded = new JdbcStreamStateStore(dataSource, 1);
        var ddl = ddl(bounded);
        String tenant = state.tenantId();
        ddl.create(create(state.streamName(), true), tenant, "creator");
        assertThatThrownBy(() -> ddl.create(create("second", false), tenant, "creator"))
                .isInstanceOf(StreamQuotaExceededException.class);
        assertThat(bounded.loadState("second")).isEmpty();

        ddl.alter(alter(state.streamName(), new AlterStreamAction.Suspend()), tenant);
        var suspended = bounded.loadState(state.streamName()).orElseThrow();
        ddl.create(create("second", false), tenant, "creator");
        assertThatThrownBy(() -> ddl.alter(alter(state.streamName(), new AlterStreamAction.Resume()), tenant))
                .isInstanceOf(StreamQuotaExceededException.class);
        assertThat(bounded.loadState(state.streamName())).contains(suspended);

        ddl.alter(alter("second", new AlterStreamAction.SetProperties(Map.of("batch_size", "5"))), tenant);
        ddl.create(create("other-tenant-stream", false), "other-tenant", "other-creator");
        ddl.alter(alter("second", new AlterStreamAction.Suspend()), tenant);
        ddl.alter(alter(state.streamName(), new AlterStreamAction.Resume()), tenant);
        var resumed = bounded.loadState(state.streamName()).orElseThrow();
        assertThat(resumed.lifecycleState()).isEqualTo(StreamLifecycleState.RUNNING);
        assertThat(resumed.epoch()).isEqualTo(suspended.epoch() + 1);
        assertThat(resumed.checkpointId()).isEqualTo(suspended.checkpointId());
        assertThat(bounded.listByTenant("other-tenant")).singleElement()
                .satisfies(other -> assertThat(other.lifecycleState()).isEqualTo(StreamLifecycleState.RUNNING));
    }

    @Test
    void twoCoordinatorsShareOneActiveCapacityDuringOrdinaryCreatesAndResumes() throws Exception {
        var first = ddl(new JdbcStreamStateStore(dataSource, 1));
        var second = ddl(new JdbcStreamStateStore(dataSource, 1));
        String tenant = state.tenantId();
        first.alter(alter(state.streamName(), new AlterStreamAction.Suspend()), tenant);

        assertExactlyOneAdmitted(() -> first.create(create("first-new", false), tenant, "creator"),
                () -> second.create(create("second-new", false), tenant, "creator"));
        var winner = states.listByTenant(tenant).stream()
                .filter(existing -> existing.lifecycleState() == StreamLifecycleState.RUNNING)
                .findFirst().orElseThrow();
        assertThat(states.listByTenant(tenant)).hasSize(2);
        first.alter(alter(winner.streamName(), new AlterStreamAction.Suspend()), tenant);

        assertExactlyOneAdmitted(() -> first.alter(alter(state.streamName(), new AlterStreamAction.Resume()), tenant),
                () -> second.create(create("third-new", false), tenant, "creator"));
        assertThat(states.listByTenant(tenant).stream()
                .filter(existing -> existing.lifecycleState() == StreamLifecycleState.RUNNING)).hasSize(1);
    }

    @Test
    void existingActiveAndStaleRevisionsKeepTheirExactSemanticsAtCapacity() {
        var bounded = new JdbcStreamStateStore(dataSource, 1);
        var ddl = ddl(bounded);
        String tenant = state.tenantId();
        var creating = state.toBuilder().streamName("creating").checkpointId("stream:creating")
                .lifecycleState(StreamLifecycleState.CREATING).build();
        assertThatThrownBy(() -> bounded.createState(creating)).isInstanceOf(StreamQuotaExceededException.class);
        assertThat(bounded.loadState("creating")).isEmpty();

        ddl.alter(alter(state.streamName(), new AlterStreamAction.Suspend()), tenant);
        var suspended = bounded.loadState(state.streamName()).orElseThrow();
        assertThat(bounded.createState(creating)).isTrue();
        assertThatThrownBy(() -> ddl.alter(alter(state.streamName(), new AlterStreamAction.Resume()), tenant))
                .isInstanceOf(StreamQuotaExceededException.class);
        ddl.alter(alter(state.streamName(), new AlterStreamAction.SetProperties(Map.of("batch_size", "5"))), tenant);
        assertThatThrownBy(() -> bounded.saveStateIfEpoch(suspended.toBuilder()
                .lifecycleState(StreamLifecycleState.RUNNING).epoch(suspended.epoch() + 1).build(), suspended.epoch()))
                .isInstanceOf(StaleEpochException.class);

        // A lower configured capacity does not invalidate previously admitted active definitions.
        assertThat(states.createState(state.toBuilder().streamName("previous")
                .checkpointId("stream:previous").build())).isTrue();
        bounded.saveState(creating.withLifecycleState(StreamLifecycleState.RUNNING));
        assertThat(bounded.loadState("creating")).get()
                .extracting(StreamState::lifecycleState).isEqualTo(StreamLifecycleState.RUNNING);
        assertThatThrownBy(() -> ddl.create(create("new-active", false), tenant, "creator"))
                .isInstanceOf(StreamQuotaExceededException.class);
    }

    private static void assertExactlyOneAdmitted(Runnable first, Runnable second) throws Exception {
        var ready = new CountDownLatch(2);
        var begin = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var a = executor.submit(() -> admitted(first, ready, begin));
            var b = executor.submit(() -> admitted(second, ready, begin));
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            begin.countDown();
            assertThat(List.of(a.get(15, TimeUnit.SECONDS), b.get(15, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(true, false);
        } finally {
            begin.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(15, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static boolean admitted(Runnable command, CountDownLatch ready, CountDownLatch begin)
            throws InterruptedException {
        ready.countDown();
        if (!begin.await(10, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting for stream admission start");
        }
        try {
            command.run();
            return true;
        } catch (StreamQuotaExceededException full) {
            return false;
        }
    }

    private static CreateStreamStatement create(String streamName, boolean ifNotExists) {
        return create(streamName, ifNotExists, Map.of());
    }

    private static CreateStreamStatement create(String streamName, boolean ifNotExists,
            Map<String, String> properties) {
        return new CreateStreamStatement(Identifier.of(streamName), ifNotExists, "kafka",
                Map.of("bootstrap.servers", "unused:9092", "topic", "orders"), "debezium-json",
                Identifier.of("orders"), properties);
    }

    private static AlterStreamStatement alter(String streamName, AlterStreamAction action) {
        return new AlterStreamStatement(Identifier.of(streamName), action);
    }

    private StreamDdlExecutor ddl() {
        return ddl(states);
    }

    private StreamDdlExecutor ddl(JdbcStreamStateStore store) {
        var loader = getClass().getClassLoader();
        return new StreamDdlExecutor(new StreamDdlContext(store, CdcRecordConverterRegistry.discover(loader),
                CdcSourceRegistry.discover(loader)));
    }
}
