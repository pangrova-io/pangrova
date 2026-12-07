package org.pangrova.streaming.cdc;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.StreamStateStore;
import org.pangrova.streaming.api.commit.CdcBatchCheckpoint;
import org.pangrova.streaming.api.commit.PrepareToken;
import org.pangrova.streaming.api.commit.SourceId;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcCommitState;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.commit.CdcCommitCoordinator;
import org.pangrova.streaming.commit.CommitParticipant;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link CdcStreamRecoveryOrchestrator}.
 *
 * <p>Uses real fakes -- no mock frameworks.</p>
 */
class CdcStreamRecoveryOrchestratorTest {

    private static final String LOCAL_COORDINATOR = "coordinator-1";
    private static final String DEAD_COORDINATOR = "coordinator-dead";
    private static final String LIVE_COORDINATOR = "coordinator-2";
    private static final String TENANT = "tenant-1";
    private static final Duration FAILED_GRACE = Duration.ofMinutes(10);

    private FakeStreamStateStore stateStore;
    private FakeCommitCoordinatorLookup coordinatorLookup;
    private FakeCommitCoordinator commitCoordinator;
    private CdcStreamRecoveryOrchestrator orchestrator;

    @BeforeEach
    void setUp() {
        stateStore = new FakeStreamStateStore();
        coordinatorLookup = new FakeCommitCoordinatorLookup();
        commitCoordinator = new FakeCommitCoordinator();
        coordinatorLookup.coordinator = commitCoordinator;

        orchestrator = new CdcStreamRecoveryOrchestrator(
                stateStore,
                coordinatorLookup,
                LOCAL_COORDINATOR,
                Set.of(LOCAL_COORDINATOR, LIVE_COORDINATOR),
                FAILED_GRACE);
    }

    @Test
    void reassignsOrphanedStreamFromDeadCoordinator() {
        Instant now = Instant.now();
        StreamState orphaned = StreamState.builder()
                .streamName("stream-orphaned")
                .tenantId(TENANT)
                .lifecycleState(StreamLifecycleState.RUNNING)
                .targetTable("catalog.schema.orders")
                .sourceProvider("kafka")
                .sourceProperties(Map.of("topic", "orders"))
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(DEAD_COORDINATOR)
                .epoch(3)
                .createdAt(now)
                .updatedAt(now)
                .build();
        stateStore.putState(orphaned);

        CdcStreamRecoveryReport report = orchestrator.recoverOnce(TENANT);

        assertEquals(1, report.orphanedReassigned());
        assertEquals(0, report.failedRecovered());
        assertTrue(report.isClean());

        StreamState recovered = stateStore.loadState("stream-orphaned").orElseThrow();
        assertEquals(LOCAL_COORDINATOR, recovered.coordinatorId());
        assertEquals(4, recovered.epoch());
        assertEquals(StreamLifecycleState.RUNNING, recovered.lifecycleState());
    }

    @Test
    void recoversFailedStreamAfterGracePeriod() {
        Instant now = Instant.now();
        Instant failedAt = now.minus(Duration.ofMinutes(15));
        StreamState failed = StreamState.builder()
                .streamName("stream-failed")
                .tenantId(TENANT)
                .lifecycleState(StreamLifecycleState.FAILED)
                .errorMessage("transient source error")
                .targetTable("catalog.schema.orders")
                .sourceProvider("kafka")
                .sourceProperties(Map.of("topic", "orders"))
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(LOCAL_COORDINATOR)
                .epoch(2)
                .createdAt(now.minus(Duration.ofHours(1)))
                .updatedAt(failedAt)
                .build();
        stateStore.putState(failed);

        CdcStreamRecoveryReport report = orchestrator.recoverOnce(TENANT);

        assertEquals(1, report.failedRecovered());
        assertEquals(0, report.orphanedReassigned());
        assertTrue(report.isClean());

        StreamState recovered = stateStore.loadState("stream-failed").orElseThrow();
        assertEquals(StreamLifecycleState.RUNNING, recovered.lifecycleState());
        assertNull(recovered.errorMessage());
        assertEquals(3, recovered.epoch());
    }

    @Test
    void doesNotRecoverFailedStreamInsideGracePeriod() {
        Instant now = Instant.now();
        Instant failedAt = now.minus(Duration.ofMinutes(5));
        StreamState failed = StreamState.builder()
                .streamName("stream-recent-failure")
                .tenantId(TENANT)
                .lifecycleState(StreamLifecycleState.FAILED)
                .errorMessage("recent error")
                .targetTable("catalog.schema.orders")
                .sourceProvider("kafka")
                .sourceProperties(Map.of("topic", "orders"))
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(LOCAL_COORDINATOR)
                .epoch(1)
                .createdAt(now.minus(Duration.ofHours(1)))
                .updatedAt(failedAt)
                .build();
        stateStore.putState(failed);

        CdcStreamRecoveryReport report = orchestrator.recoverOnce(TENANT);

        assertEquals(0, report.totalActions());
        assertFalse(report.hadWork());
    }

    @Test
    void skipsDroppedAndCreatingStreams() {
        Instant now = Instant.now();
        stateStore.putState(StreamState.builder()
                .streamName("stream-dropped")
                .tenantId(TENANT)
                .lifecycleState(StreamLifecycleState.DROPPED)
                .targetTable("catalog.schema.t1")
                .sourceProvider("kafka")
                .sourceProperties(Map.of())
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(DEAD_COORDINATOR)
                .epoch(1)
                .createdAt(now)
                .updatedAt(now)
                .build());
        stateStore.putState(StreamState.builder()
                .streamName("stream-creating")
                .tenantId(TENANT)
                .lifecycleState(StreamLifecycleState.CREATING)
                .targetTable("catalog.schema.t2")
                .sourceProvider("kafka")
                .sourceProperties(Map.of())
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(DEAD_COORDINATOR)
                .epoch(1)
                .createdAt(now)
                .updatedAt(now)
                .build());

        CdcStreamRecoveryReport report = orchestrator.recoverOnce(TENANT);

        assertEquals(2, report.streamsScanned());
        assertEquals(0, report.totalActions());
    }

    @Test
    void recoversInFlightTransactionsForRunningStreams() {
        Instant now = Instant.now();
        SourceId source = new SourceId("checkpoint-1");
        PrepareToken token = new PrepareToken(UUID.randomUUID(), source,
                new CdcBatchCheckpoint(List.of(
                        new org.pangrova.streaming.api.commit.OffsetRange("topic", 0, 0, 100))),
                now.plus(Duration.ofMinutes(5)));
        commitCoordinator.addInFlight(source, token);

        StreamState running = StreamState.builder()
                .streamName("stream-running")
                .tenantId(TENANT)
                .checkpointId("checkpoint-1")
                .lifecycleState(StreamLifecycleState.RUNNING)
                .targetTable("catalog.schema.orders")
                .sourceProvider("kafka")
                .sourceProperties(Map.of("topic", "orders"))
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(LOCAL_COORDINATOR)
                .epoch(1)
                .createdAt(now)
                .updatedAt(now)
                .build();
        stateStore.putState(running);

        CdcStreamRecoveryReport report = orchestrator.recoverOnce(TENANT);

        assertEquals(1, report.inFlightTransactionsRecovered());
    }

    @Test
    void doesNotReconcileStreamsOwnedByAnotherLiveCoordinator() {
        Instant now = Instant.now();
        SourceId source = new SourceId("checkpoint-1");
        commitCoordinator.addInFlight(source, new PrepareToken(UUID.randomUUID(), source,
                new CdcBatchCheckpoint(List.of(
                        new org.pangrova.streaming.api.commit.OffsetRange("topic", 0, 0, 100))),
                now.plus(Duration.ofMinutes(5))));
        stateStore.putState(StreamState.builder()
                .streamName("stream-other-live")
                .tenantId(TENANT)
                .checkpointId("checkpoint-1")
                .lifecycleState(StreamLifecycleState.RUNNING)
                .targetTable("catalog.schema.orders")
                .sourceProvider("kafka")
                .sourceProperties(Map.of("topic", "orders"))
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(LIVE_COORDINATOR)
                .epoch(5)
                .createdAt(now)
                .updatedAt(now)
                .build());

        CdcStreamRecoveryReport report = orchestrator.recoverOnce(TENANT);

        assertEquals(0, report.totalActions());
        assertEquals(0, report.inFlightTransactionsRecovered());
        assertEquals(5, stateStore.loadState("stream-other-live").orElseThrow().epoch());
    }

    @Test
    void retriesLocalInFlightRecoveryWithoutBumpingItsEpoch() {
        Instant now = Instant.now();
        SourceId source = new SourceId("checkpoint-1");
        commitCoordinator.addInFlight(source, new PrepareToken(UUID.randomUUID(), source,
                new CdcBatchCheckpoint(List.of(
                        new org.pangrova.streaming.api.commit.OffsetRange("topic", 0, 0, 100))),
                now.plus(Duration.ofMinutes(5))));
        commitCoordinator.failNextRecovery = true;
        stateStore.putState(StreamState.builder()
                .streamName("stream-retry")
                .tenantId(TENANT)
                .checkpointId("checkpoint-1")
                .lifecycleState(StreamLifecycleState.RUNNING)
                .targetTable("catalog.schema.orders")
                .sourceProvider("kafka")
                .sourceProperties(Map.of("topic", "orders"))
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(LOCAL_COORDINATOR)
                .epoch(2)
                .createdAt(now)
                .updatedAt(now)
                .build());

        CdcStreamRecoveryReport failed = orchestrator.recoverOnce(TENANT);
        assertEquals(1, failed.streamsFailed());
        assertEquals(2, stateStore.loadState("stream-retry").orElseThrow().epoch());

        CdcStreamRecoveryReport retried = orchestrator.recoverOnce(TENANT);
        assertTrue(retried.isClean());
        assertEquals(1, retried.inFlightTransactionsRecovered());
        assertEquals(2, stateStore.loadState("stream-retry").orElseThrow().epoch());
    }

    @Test
    void secondReclaimerDoesNotBumpTheEpochAgain() {
        Instant now = Instant.now();
        StreamState orphaned = StreamState.builder()
                .streamName("stream-race")
                .tenantId(TENANT)
                .lifecycleState(StreamLifecycleState.RUNNING)
                .targetTable("catalog.schema.orders")
                .sourceProvider("kafka")
                .sourceProperties(Map.of("topic", "orders"))
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(DEAD_COORDINATOR)
                .epoch(3)
                .createdAt(now)
                .updatedAt(now)
                .build();
        stateStore.putState(orphaned);
        var second = new CdcStreamRecoveryOrchestrator(stateStore, coordinatorLookup,
                LIVE_COORDINATOR, Set.of(LOCAL_COORDINATOR, LIVE_COORDINATOR), FAILED_GRACE);

        assertEquals(1, orchestrator.recoverOnce(TENANT).orphanedReassigned());
        var afterFirst = stateStore.loadState("stream-race").orElseThrow();
        assertEquals(LOCAL_COORDINATOR, afterFirst.coordinatorId());
        assertEquals(4, afterFirst.epoch());

        CdcStreamRecoveryReport secondReport = second.recoverOnce(TENANT);
        assertEquals(0, secondReport.orphanedReassigned());
        var afterSecond = stateStore.loadState("stream-race").orElseThrow();
        assertEquals(LOCAL_COORDINATOR, afterSecond.coordinatorId());
        assertEquals(4, afterSecond.epoch());
    }

    @Test
    void handlesRecoveryFailureGracefully() {
        Instant now = Instant.now();
        StreamState orphaned = StreamState.builder()
                .streamName("stream-will-fail")
                .tenantId(TENANT)
                .lifecycleState(StreamLifecycleState.RUNNING)
                .targetTable("catalog.schema.orders")
                .sourceProvider("kafka")
                .sourceProperties(Map.of("topic", "orders"))
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(DEAD_COORDINATOR)
                .epoch(1)
                .createdAt(now)
                .updatedAt(now)
                .build();
        stateStore.putState(orphaned);
        stateStore.failOnSave = true;

        CdcStreamRecoveryReport report = orchestrator.recoverOnce(TENANT);

        assertEquals(1, report.streamsFailed());
        assertFalse(report.isClean());
        assertEquals(1, report.errors().size());
    }

    @Test
    void doesNotReassignStreamFromLiveCoordinator() {
        Instant now = Instant.now();
        StreamState live = StreamState.builder()
                .streamName("stream-live")
                .tenantId(TENANT)
                .lifecycleState(StreamLifecycleState.RUNNING)
                .targetTable("catalog.schema.orders")
                .sourceProvider("kafka")
                .sourceProperties(Map.of("topic", "orders"))
                .sourceFormat("debezium-json")
                .creatorIdentity("admin")
                .coordinatorId(LIVE_COORDINATOR)
                .epoch(5)
                .createdAt(now)
                .updatedAt(now)
                .build();
        stateStore.putState(live);

        CdcStreamRecoveryReport report = orchestrator.recoverOnce(TENANT);

        assertEquals(0, report.orphanedReassigned());
        StreamState unchanged = stateStore.loadState("stream-live").orElseThrow();
        assertEquals(LIVE_COORDINATOR, unchanged.coordinatorId());
        assertEquals(5, unchanged.epoch());
    }

    // --- Fakes ---

    private static final class FakeStreamStateStore implements StreamStateStore {
        private final Map<String, StreamState> states = new ConcurrentHashMap<>();
        private boolean failOnSave;

        void putState(StreamState state) {
            states.put(state.streamName(), state);
        }

        @Override
        public boolean createState(StreamState state) {
            if (states.containsKey(state.streamName())) return false;
            states.put(state.streamName(), state);
            return true;
        }

        @Override
        public void saveState(StreamState state) {
            saveStateIfEpoch(state, state.epoch());
        }

        @Override
        public Optional<StreamState> loadState(String streamName) {
            return Optional.ofNullable(states.get(streamName));
        }

        @Override
        public List<StreamState> listByTenant(String tenantId) {
            return states.values().stream()
                    .filter(s -> s.tenantId().equals(tenantId))
                    .toList();
        }

        @Override
        public boolean delete(StreamState state) {
            return states.remove(state.streamName()) != null;
        }

        @Override
        public void saveStateIfEpoch(StreamState state, long expectedEpoch) {
            if (failOnSave) throw new IllegalStateException("simulated save failure");
            StreamState current = states.get(state.streamName());
            if (current == null || current.epoch() != expectedEpoch) {
                throw new org.pangrova.common.exception.StaleEpochException(
                        state.streamName(), current == null ? -1 : current.epoch());
            }
            states.put(state.streamName(), state);
        }
    }

    private static final class FakeCommitCoordinatorLookup
            implements CdcStreamRecoveryOrchestrator.CommitCoordinatorLookup {
        private CdcCommitCoordinator coordinator;

        @Override
        public CdcCommitCoordinator findFor(String sourceProvider) {
            return coordinator;
        }
    }

    private static final class FakeCommitCoordinator implements CdcCommitCoordinator {
        private final Map<SourceId, List<PrepareToken>> inFlight = new HashMap<>();
        private boolean failNextRecovery;

        void addInFlight(SourceId source, PrepareToken token) {
            inFlight.computeIfAbsent(source, k -> new ArrayList<>()).add(token);
        }

        @Override
        public PrepareToken prepare(SourceId source, CdcBatchCheckpoint checkpoint, String dedupKey) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void commit(PrepareToken token) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void rollback(PrepareToken token) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void rollback(PrepareToken token, List<CommitParticipant> participants) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<PrepareToken> recover(SourceId source) {
            if (failNextRecovery) {
                failNextRecovery = false;
                throw new IllegalStateException("simulated transient recovery failure");
            }
            return inFlight.getOrDefault(source, List.of());
        }

        @Override
        public boolean executeAtomicCommit(SourceId source, CdcBatchCheckpoint checkpoint,
                String dedupKey, List<CommitParticipant> participants) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<TopicPartitionOffset, Long> findLastCommittedOffsets(SourceId source) {
            return Map.of();
        }
    }
}
