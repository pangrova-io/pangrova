package org.pangrova.persistence.query.postgresql.state;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal.DrainReceipt;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.session.JournalSessionPayload;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Tag("integration")
class JournalLiveReadCheckpointIntegrationTest {
    private static final Duration LEASE = Duration.ofMinutes(1);
    private static final byte[] CHECKPOINT = {1, 2, 3};

    @Test
    void onlyOriginalAdmissionCanFreezeOnceBeforeAnyIssuance() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("live_read_checkpoint");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        String url;
        try (var connection = db.getConnection()) {
            url = connection.getMetaData().getURL();
        }
        var anchors = new JdbcExecutionAnchorStore(db);
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", url, 50, 20, 24, 50_000))) {
            var original = anchors.tryAcquire("original-read", "coordinator", "first", LEASE).orElseThrow();
            var acceptance = accept(journal, original, "a".repeat(64));
            assertThat(journal.freezeLiveReadCheckpoint(original, UUID.randomUUID(), CHECKPOINT)).isFalse();
            assertThat(journal.freezeLiveReadCheckpoint(original, acceptance, CHECKPOINT)).isTrue();
            issue(journal, original);
            assertThat(journal.freezeLiveReadCheckpoint(original, acceptance, CHECKPOINT)).isTrue();
            assertThat(journal.freezeLiveReadCheckpoint(original, acceptance, new byte[] {4})).isFalse();
            assertThat(anchors.yield(original)).isTrue();
            var recovery = anchors.tryAcquire(original.executionId(), "coordinator", "next", LEASE).orElseThrow();
            assertThat(journal.freezeLiveReadCheckpoint(original, acceptance, CHECKPOINT)).isFalse();
            assertThat(journal.freezeLiveReadCheckpoint(recovery, acceptance, CHECKPOINT)).isFalse();

            var late = anchors.tryAcquire("late-read", "coordinator", "first", LEASE).orElseThrow();
            var lateAcceptance = accept(journal, late, "b".repeat(64));
            issue(journal, late);
            assertThat(journal.freezeLiveReadCheckpoint(late, lateAcceptance, CHECKPOINT)).isFalse();
        }
    }

    @Test
    void observationRequiresClaimAndFreshMatchingExplicitRequestWithoutChangingRecoveryState() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("live_read_checkpoint_observe");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        String url;
        try (var connection = db.getConnection()) {
            url = connection.getMetaData().getURL();
        }
        var anchors = new JdbcExecutionAnchorStore(db);
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", url, 50, 20, 24, 50_000))) {
            var original = anchors.tryAcquire("observed-read", "coordinator", "first", LEASE).orElseThrow();
            var key = "c".repeat(64);
            var retry = new QueryAcceptanceRequest("reader", key, "e".repeat(64));
            var event = accept(journal, original, key);
            assertThat(journal.freezeLiveReadCheckpoint(original, event, CHECKPOINT)).isTrue();
            assertThat(journal.observeLiveReadCheckpoint(original, "tenant", retry)).isEmpty();
            issue(journal, original);

            assertThat(anchors.yield(original)).isTrue();
            var recovery = anchors.tryAcquire(original.executionId(), "coordinator", "next", LEASE).orElseThrow();
            assertThat(journal.observeLiveReadCheckpoint(recovery, "other-tenant", retry)).isEmpty();
            assertThat(journal.observeLiveReadCheckpoint(recovery, "tenant",
                    new QueryAcceptanceRequest("reader", key, "d".repeat(64)))).isEmpty();
            assertThat(journal.observeLiveReadCheckpoint(recovery, "tenant",
                    new QueryAcceptanceRequest("reader", key, "e".repeat(64), null, false))).isEmpty();
            var observed = journal.observeLiveReadCheckpoint(recovery, "tenant", retry).orElseThrow();
            assertThat(observed.eventId()).isEqualTo(event);
            assertThat(observed.bytes()).containsExactly(CHECKPOINT);
            assertThat(observed.originalIssuances()).extracting(TaskStateEvent::taskId).containsExactly("original-task");
            assertThat(observed.observedDrain()).isEqualTo(RecoveredTaskDrainOutcome.PENDING_RECEIPTS);
            assertThat(journal.observeLiveReadCheckpoint(recovery, "tenant", retry)).isPresent();
            assertThat(journal.observeLiveReadCheckpoint(original, "tenant", retry)).isEmpty();
            assertThat(anchors.yield(recovery)).isTrue();
            assertThat(journal.observeLiveReadCheckpoint(recovery, "tenant", retry)).isEmpty();
        }
    }

    @Test
    void issuanceAlreadyHoldingTheAnchorWinsBeforeFirstCheckpoint() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("live_read_checkpoint_race");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        String url;
        try (var connection = db.getConnection()) {
            url = connection.getMetaData().getURL();
        }
        var owner = new JdbcExecutionAnchorStore(db)
                .tryAcquire("racing-read", "coordinator", "first", LEASE).orElseThrow();
        var worker = Executors.newSingleThreadExecutor();
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", url, 50, 20, 24, 50_000));
                var dispatched = db.getConnection()) {
            var acceptance = accept(journal, owner, "d".repeat(64));
            dispatched.setAutoCommit(false);
            JournalTaskIssuanceSql.insert(dispatched, List.of(issued(owner)));
            var checkpoint = worker.submit(() -> {
                try (var connection = db.getConnection()) {
                    connection.setClientInfo("ApplicationName", "live-read-checkpoint-race");
                    connection.setAutoCommit(false);
                    var accepted = JournalLiveReadCheckpointSql.freeze(connection, owner, acceptance, CHECKPOINT);
                    connection.commit();
                    return accepted;
                }
            });
            await().atMost(Duration.ofSeconds(5)).until(() -> checkpointWaitsOnIssuer(db));
            dispatched.commit();
            assertThat(checkpoint.get(5, TimeUnit.SECONDS)).isFalse();
        } finally {
            worker.shutdownNow();
        }
    }

    @Test
    void originalExchangeRegistrationAndFinalizationSurviveReconnectAndCannotBeReplaced() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("live_read_shuffle_evidence");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        String url;
        try (var connection = db.getConnection()) {
            url = connection.getMetaData().getURL();
        }
        var anchors = new JdbcExecutionAnchorStore(db);
        var owner = anchors.tryAcquire("exact-shuffle-read", "coordinator", "first", LEASE).orElseThrow();
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", url, 50, 20, 24, 50_000))) {
            var event = accept(journal, owner, "f".repeat(64));
            var registration = new byte[] {15};
            var finalization = new byte[] {17};
            var different = new byte[] {19};
            assertThat(journal.recordOriginalShuffle(owner, event, 2, 3, registration, null)).isFalse();
            assertThat(journal.freezeLiveReadCheckpoint(owner, event, CHECKPOINT)).isTrue();
            assertThat(journal.recordOriginalShuffle(owner, event, 2, 3, registration, finalization)).isFalse();
            assertThat(journal.recordOriginalShuffle(owner, event, 2, 3, registration, null)).isTrue();
            assertThat(journal.recordOriginalShuffle(owner, event, 2, 3, different, finalization)).isFalse();
            assertThat(journal.recordOriginalShuffle(owner, event, 2, 3, registration, finalization)).isTrue();
            assertThat(journal.recordOriginalShuffle(owner, event, 2, 3, registration, null)).isTrue();
            assertThat(journal.recordOriginalShuffle(owner, event, 2, 3, registration, different)).isFalse();
            assertThat(journal.recordOriginalShuffle(owner, event, 2, 3, registration, finalization)).isTrue();
            assertThat(anchors.yield(owner)).isTrue();
            var next = anchors.tryAcquire(owner.executionId(), "coordinator", "successor", LEASE).orElseThrow();
            assertThat(journal.recordOriginalShuffle(owner, event, 2, 3, registration, finalization)).isFalse();
            assertThat(journal.recordOriginalShuffle(next, event, 2, 3, registration, finalization)).isFalse();
            var retry = new QueryAcceptanceRequest("reader", "f".repeat(64), "e".repeat(64));
            var saved = journal.observeLiveReadCheckpoint(next, "tenant", retry).orElseThrow();
            assertThat(saved.shuffle()).hasSize(1);
            assertThat(saved.observedDrain()).isEqualTo(RecoveredTaskDrainOutcome.CONFIRMED);
            assertThat(journal.observeLiveReadCheckpoint(next, "tenant", retry)).isPresent();
            var exact = saved.shuffle().values().iterator().next();
            assertThat(exact.registration()).containsExactly(registration);
            assertThat(exact.publication()).containsExactly(finalization);
            assertThat(journal.observeLiveReadCheckpoint(next, "other-tenant", retry)).isEmpty();
            try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                    SELECT live_read_shuffle_evidence -> '2:3' ->> 'registration',
                           live_read_shuffle_evidence -> '2:3' ->> 'publication'
                    FROM query_state_journal WHERE query_id = ? AND event_id = ?
                    """)) {
                statement.setString(1, owner.executionId());
                statement.setObject(2, event);
                try (var row = statement.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getString(1)).isEqualTo("0f");
                    assertThat(row.getString(2)).isEqualTo("11");
                }
            }
            // Existing cleanup can still make the authoritative terminal decision; observation must never do it.
            assertThat(journal.confirmRecoveredTaskDrains(next)).isEqualTo(RecoveredTaskDrainOutcome.CONFIRMED);
            assertThat(journal.observeLiveReadCheckpoint(next, "tenant", retry)).isEmpty();
        }
    }

    @Test
    void exactRecoveryCanOnlyRecordOnePreviouslyUntouchedOutputCohort() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("live_read_result_issuance");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        String url;
        try (var connection = db.getConnection()) {
            url = connection.getMetaData().getURL();
        }
        var anchors = new JdbcExecutionAnchorStore(db);
        var owner = anchors.tryAcquire("exact-result-read", "coordinator", "first", LEASE).orElseThrow();
        var graph = "d".repeat(64);
        var checkpoint = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsBytes(java.util.Map.of(
                "graphSha256", graph, "resultStage", 1, "resultPartitions", 1, "resultProducers", List.of(0)));
        var registration = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsBytes(java.util.Map.of(
                "graphSha256", graph, "publication", java.util.Map.of("queryId", owner.executionId(),
                        "stageId", 0, "generation", 1, "allocationId", "original-shuffle")));
        var retry = new QueryAcceptanceRequest("reader", "9".repeat(64), "e".repeat(64));
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", url, 50, 20, 24, 50_000))) {
            var event = accept(journal, owner, "9".repeat(64));
            assertThat(journal.freezeLiveReadCheckpoint(owner, event, checkpoint)).isTrue();
            assertThat(journal.recordOriginalShuffle(owner, event, 0, 1, registration, null)).isTrue();
            assertThat(journal.recordOriginalShuffle(owner, event, 0, 1, registration, new byte[] {2})).isTrue();
            issue(journal, owner);
            assertThat(anchors.yield(owner)).isTrue();
            var next = anchors.tryAcquire(owner.executionId(), "coordinator", "successor", LEASE).orElseThrow();
            var result = resultAttempt(next, 1, "unissued-output");
            assertThat(journal.mayAwaitOriginalReadRetry(next)).isFalse();
            var beforeDrain = journal.observeLiveReadCheckpoint(next, "tenant", retry).orElseThrow();
            assertThat(journal.issueRecoveredResult(next, "tenant", retry, beforeDrain, 1, List.of(result)))
                    .isFalse();
            var pending = journal.pendingTaskDrains(next, 0).get(0);
            var exit = new org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal.DrainReceipt(
                    pending.rowId(), new byte[] {1});
            assertThat(journal.retainTaskDrains(next, List.of(exit))).isTrue();
            assertThat(journal.mayAwaitOriginalReadRetry(owner)).isFalse();
            assertThat(journal.mayAwaitOriginalReadRetry(next)).isTrue();
            var original = journal.observeLiveReadCheckpoint(next, "tenant", retry).orElseThrow();
            assertThat(journal.issueRecoveredResult(
                    next, "incorrect-tenant", retry, original, 1, List.of(result))).isFalse();
            var missing = new org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint(
                    original.eventId(), original.bytes(), java.util.Map.of(), original.originalIssuances(),
                    original.observedDrain());
            assertThat(journal.issueRecoveredResult(next, "tenant", retry, missing, 1, List.of(result))).isFalse();
            var evidence = original.shuffle().entrySet().iterator().next();
            var changed = new org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint(
                    original.eventId(), original.bytes(), java.util.Map.of(evidence.getKey(),
                            new org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleEvidence(
                                    evidence.getValue().registration(), new byte[] {3})),
                    original.originalIssuances(), original.observedDrain());
            assertThat(journal.issueRecoveredResult(next, "tenant", retry, changed, 1, List.of(result))).isFalse();
            assertThat(JournalLiveReadCheckpointSql.matchesResultTopology(original, 1, 1)).isTrue();
            assertThat(JournalLiveReadCheckpointSql.matchesResultTopology(original, 1, 2)).isFalse();
            var twoProducers = "{\"resultStage\":1,\"resultPartitions\":1,\"resultProducers\":[0,2]}";
            var incomplete = new org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint(
                    original.eventId(), twoProducers.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    original.shuffle(), original.originalIssuances(), original.observedDrain());
            assertThat(JournalLiveReadCheckpointSql.matchesResultTopology(incomplete, 1, 1)).isFalse();
            assertThat(journal.issueRecoveredResult(next, "tenant", retry, original, 1, List.of(result))).isFalse();
            verifyOriginalReadIntent(journal, next, retry, beforeDrain, original, result);
            assertThat(journal.mayAwaitOriginalReadRetry(next)).isFalse();
            assertThat(journal.issueRecoveredResult(next, "tenant", retry, original, 1,
                    List.of(resultAttempt(next, 1, "different-output")))).isFalse();
            var starters = Executors.newFixedThreadPool(2);
            try {
                var barrier = new java.util.concurrent.CountDownLatch(1);
                var first = starters.submit(() -> {
                    barrier.await();
                    return journal.issueRecoveredResult(next, "tenant", retry, original, 1, List.of(result));
                });
                var second = starters.submit(() -> {
                    barrier.await();
                    return journal.issueRecoveredResult(next, "tenant", retry, original, 1,
                            List.of(resultAttempt(next, 1, "duplicate-output")));
                });
                barrier.countDown();
                assertThat(List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
                        .containsExactlyInAnyOrder(true, false);
            } finally {
                starters.shutdownNow();
            }
            try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                    SELECT count(*) FROM task_state_journal WHERE query_id = ? AND stage_id = 1
                    """)) {
                statement.setString(1, owner.executionId());
                try (var row = statement.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getLong(1)).isOne();
                }
            }
            verifyResultRetirement(db, journal, owner, next, result);
        }
    }

    @Test
    void adaptiveLayoutReservationCommitsOneImmutableProposalWithoutIssuingTasks() throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource("adaptive_compute_election");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        String url;
        try (var connection = db.getConnection()) {
            url = connection.getMetaData().getURL();
        }
        var anchors = new JdbcExecutionAnchorStore(db);
        var owner = anchors.tryAcquire("adaptive-election", "coordinator", "first", LEASE).orElseThrow();
        var retry = new QueryAcceptanceRequest("reader", "1".repeat(64), "e".repeat(64));
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", url, 50, 20, 24, 50_000))) {
            var event = accept(journal, owner, retry.idempotencyKeyDigest());
            primeAdaptivePredecessor(journal, owner, event);
            assertThat(anchors.yield(owner)).isTrue();
            var next = anchors.tryAcquire(owner.executionId(), "coordinator", "next", LEASE).orElseThrow();
            var beforeDrain = journal.observeLiveReadCheckpoint(next, "tenant", retry).orElseThrow();
            byte[] candidate = adaptiveProposal(event, retry, "7".repeat(64));
            byte[] alternative = adaptiveProposal(event, retry, "8".repeat(64));
            assertThat(journal.reserveOriginalAdaptiveLayout(next, "tenant", retry, beforeDrain, candidate)).isFalse();
            var pending = journal.pendingTaskDrains(next, 0).get(0);
            assertThat(journal.retainTaskDrains(next, List.of(new DrainReceipt(pending.rowId(), new byte[] {1}))))
                    .isTrue();
            var observed = journal.observeLiveReadCheckpoint(next, "tenant", retry).orElseThrow();
            assertThat(journal.reserveOriginalAdaptiveLayout(owner, "tenant", retry, observed, candidate)).isFalse();
            assertThat(journal.reserveOriginalAdaptiveLayout(next, "wrong-tenant", retry, observed, candidate))
                    .isFalse();
            assertThat(journal.reserveOriginalAdaptiveLayout(next, "tenant", retry, beforeDrain, candidate)).isFalse();
            byte[] winner = electAdaptiveProposal(journal, next, retry, observed, candidate, alternative);
            assertThat(journal.mayAwaitOriginalReadRetry(next)).isFalse();
            assertThat(journal.mayAwaitOriginalAdaptiveRetry(next)).isTrue();
            assertThat(journal.mayAwaitOriginalAdaptiveRetry(owner)).isFalse();
            var retained = adaptiveReservationBytes(db, next, event);
            assertThat(retained).containsExactly(winner);
            assertThat(journal.reopenOriginalAdaptiveLayout(next, "tenant", retry).orElseThrow())
                    .containsExactly(winner);
            assertThat(journal.reopenOriginalAdaptiveLayout(next, "wrong-tenant", retry)).isEmpty();
            assertThat(journal.reopenOriginalAdaptiveLayout(next, "tenant",
                    new QueryAcceptanceRequest("another-reader", retry.idempotencyKeyDigest(),
                            retry.requestFingerprint()))).isEmpty();
            assertThat(journal.reopenOriginalAdaptiveLayout(owner, "tenant", retry)).isEmpty();
            assertThat(journal.reserveOriginalAdaptiveLayout(next, "tenant", retry, observed, winner)).isTrue();
            assertThat(journal.observeLiveReadCheckpoint(next, "tenant", retry).orElseThrow().originalIssuances())
                    .containsExactlyElementsOf(observed.originalIssuances());
            assertThat(anchors.yield(next)).isTrue();
            var third = anchors.tryAcquire(owner.executionId(), "coordinator", "third", LEASE).orElseThrow();
            assertThat(journal.reopenOriginalAdaptiveLayout(next, "tenant", retry)).isEmpty();
            assertThat(journal.mayAwaitOriginalAdaptiveRetry(next)).isFalse();
            assertThat(journal.mayAwaitOriginalAdaptiveRetry(third)).isTrue();
            assertThat(journal.reopenOriginalAdaptiveLayout(third, "tenant", retry).orElseThrow())
                    .containsExactly(winner);
            assertExactProspectiveComputeIssuance(third, winner);
            assertDurableComputeIssuanceStopsReplan(anchors, journal, third, retry, winner);
        }
    }

    @Test
    void adaptiveComputeIssuanceCommitsTheReservedAllocationAndExactTasksTogether() throws Exception {
        verifyAdaptiveComputeHandoff(false);
    }

    @Test
    void completedAdaptiveComputeOnlyHandsOffToTheOriginalReadOnlyResultAndRetiresBothCohorts() throws Exception {
        verifyAdaptiveComputeHandoff(true);
    }

    private static void verifyAdaptiveComputeHandoff(boolean finishResult) throws Exception {
        var db = SharedPostgresContainer.isolatedDataSource(
                finishResult ? "adaptive_result_handoff" : "adaptive_compute_issuance");
        Flyway.configure().dataSource(db).locations("classpath:db/migration").load().migrate();
        String url;
        try (var connection = db.getConnection()) {
            url = connection.getMetaData().getURL();
        }
        var anchors = new JdbcExecutionAnchorStore(db);
        var first = anchors.tryAcquire(
                finishResult ? "adaptive-cohort-with-result" : "adaptive-cohort", "coordinator", "first", LEASE)
                .orElseThrow();
        var retry = new QueryAcceptanceRequest("reader", finishResult ? "ab".repeat(32) : "2".repeat(64), "e".repeat(64));
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", url, 50, 20, 24, 50_000))) {
            var event = accept(journal, first, retry.idempotencyKeyDigest());
            primeAdaptivePredecessor(journal, first, event);
            assertThat(anchors.yield(first)).isTrue();
            var second = anchors.tryAcquire(first.executionId(), "coordinator", "second", LEASE).orElseThrow();
            var pending = journal.pendingTaskDrains(second, 0).get(0);
            assertThat(journal.retainTaskDrains(second, List.of(new DrainReceipt(pending.rowId(), new byte[] {1}))))
                    .isTrue();
            var observed = journal.observeLiveReadCheckpoint(second, "tenant", retry).orElseThrow();
            assertThat(journal.mayAwaitOriginalAdaptiveRetry(second)).isTrue();
            assertThat(journal.mayAwaitOriginalAdaptiveRetry(first)).isFalse();
            var selected = adaptiveProposal(event, retry, "7".repeat(64));
            var other = adaptiveProposal(event, retry, "8".repeat(64));
            var registration = assertExactProspectiveComputeIssuance(second, selected);
            var task = resultAttempt(second, 1, "single-compute-task");
            var cohort = List.of(task);
            byte[] publication = CanonicalJsonMapper.writeValueAsBytes(
                    Map.of("contentSha256", "9".repeat(64), "wireSha256", "a".repeat(64)));
            assertThat(journal.publishOriginalAdaptiveCompute(second, "tenant", retry,
                    selected, 1, registration, publication)).isFalse();
            assertThat(journal.issueOriginalAdaptiveCompute(second, "tenant", retry, observed,
                    selected, 1, registration, cohort)).isFalse();
            assertThat(journal.reserveOriginalAdaptiveLayout(second, "tenant", retry, observed, selected)).isTrue();
            assertThat(journal.issueOriginalAdaptiveCompute(second, "tenant", retry, observed,
                    selected, 1, registration, cohort)).isFalse();
            var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.parseFrom(task.issuance().admissionSeal());
            var part = new org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent.PartitionIntent(
                    0, task.issuance().drainIdentity().attemptSha256(), seal.getDeadlineEpochMs(), List.of("frozen-input"));
            var intent = new org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent(second.executionId(),
                    second.ownerId(), second.ownerIncarnation(), second.fencingToken(), 1, 1,
                    "same-original-compute-output", List.of(part)).encode();
            assertThat(journal.reserveOriginalAdaptiveShuffleIntent(second, "tenant", retry, observed,
                    other, registration, intent)).isFalse();
            assertThat(journal.reserveOriginalAdaptiveShuffleIntent(second, "tenant", retry, observed,
                    selected, registration, intent)).isTrue();
            assertThat(journal.issueOriginalAdaptiveCompute(second, "tenant", retry, observed,
                    selected, 1, registration, cohort)).isTrue();
            assertThat(journal.issueOriginalAdaptiveCompute(second, "tenant", retry, observed,
                    selected, 1, registration, cohort)).isFalse();
            var exactIntent = org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent.decode(intent);
            assertAdaptiveExitCohort(db, second, exactIntent, false);
            assertThat(journal.observeOriginalResultFrontier(second, "tenant", retry)).isEmpty();
            verifyCurrentResultExit(db, journal, second, task);
            assertAdaptiveExitCohort(db, second, exactIntent, true);
            assertAdaptiveExitCohort(db, first, exactIntent, false);
            assertThat(journal.observeOriginalResultFrontier(second, "tenant", retry)).isEmpty();
            assertThat(journal.publishOriginalAdaptiveCompute(second, "wrong-tenant", retry,
                    selected, 1, registration, publication)).isFalse();
            assertThat(journal.publishOriginalAdaptiveCompute(second, "tenant", retry,
                    selected, 2, registration, publication)).isFalse();
            assertThat(journal.publishOriginalAdaptiveCompute(second, "tenant", retry,
                    selected, 1, registration, publication)).isTrue();
            assertThat(journal.publishOriginalAdaptiveCompute(second, "tenant", retry,
                    selected, 1, registration, publication)).isTrue();
            assertThat(journal.observeOriginalResultFrontier(second, "wrong-tenant", retry)).isEmpty();
            assertThat(journal.observeOriginalResultFrontier(second, "tenant", retry)).hasValueSatisfying(frontier ->
                    assertThat(frontier.originalIssuances()).contains(task));
            byte[] different = CanonicalJsonMapper.writeValueAsBytes(
                    Map.of("contentSha256", "8".repeat(64), "wireSha256", "a".repeat(64)));
            assertThat(journal.publishOriginalAdaptiveCompute(second, "tenant", retry,
                    selected, 1, registration, different)).isFalse();
            if (finishResult) {
                verifyAdaptiveResultFinish(db, journal, second, retry);
                return;
            }
            var beforeLoss = journal.observeOriginalResultFrontier(second, "tenant", retry).orElseThrow();
            var oldOutput = resultAttempt(second, 2, "unissued-before-next-owner");
            assertThat(journal.prepareRecoveredReadIntent(second, "tenant", retry, beforeLoss,
                    adaptiveResultIntent(second, oldOutput))).isTrue();
            assertThat(anchors.yield(second)).isTrue();
            var third = anchors.tryAcquire(first.executionId(), "coordinator", "third", LEASE).orElseThrow();
            assertThat(journal.issueRecoveredResult(second, "tenant", retry, beforeLoss, 2, List.of(oldOutput))).isFalse();
            assertThat(journal.publishOriginalAdaptiveCompute(third, "tenant", retry,
                    selected, 1, registration, publication)).isFalse();
            var reopened = journal.observeLiveReadCheckpoint(third, "tenant", retry).orElseThrow();
            assertThat(reopened.originalIssuances()).contains(task).noneMatch(t -> t.stageId() == 2);
            var slot = new org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt(1, 1);
            assertThat(reopened.shuffle().get(slot).registration()).containsExactly(registration);
            assertThat(reopened.shuffle().get(slot).publication()).containsExactly(publication);
            assertThat(journal.mayAwaitOriginalAdaptiveRetry(third)).isTrue();
            assertThat(journal.observeOriginalResultFrontier(third, "other-tenant", retry)).isEmpty();
            assertThat(journal.observeOriginalResultFrontier(third, "tenant", retry)).hasValueSatisfying(frontier ->
                    assertThat(frontier.originalIssuances()).contains(task));
            verifyAdaptiveResultFinish(db, journal, third, retry);
        }
    }

    private static void verifyAdaptiveResultFinish(DataSource db, JdbcQueryStateJournal journal,
            ExecutionAnchor owner, QueryAcceptanceRequest retry) throws Exception {
        var frontier = journal.observeOriginalResultFrontier(owner, "tenant", retry).orElseThrow();
        var result = resultAttempt(owner, 2, "only-original-output");
        byte[] intent = adaptiveResultIntent(owner, result);
        assertThat(journal.issueRecoveredResult(owner, "tenant", retry, frontier, 2, List.of(result))).isFalse();
        assertThat(journal.prepareRecoveredReadIntent(owner, "tenant", retry, frontier, intent)).isTrue();
        assertThat(journal.issueRecoveredResult(owner, "tenant", retry, frontier, 2, List.of(result))).isTrue();
        assertThat(journal.issueRecoveredResult(owner, "tenant", retry, frontier, 2, List.of(result))).isFalse();
        verifyCurrentResultExit(db, journal, owner, result);
        var terminal = new org.pangrova.query.api.journal.QueryStateEvent(
                JournalEventContext.create(System.currentTimeMillis(), owner.ownerId()), owner.executionId(),
                null, null, "FINISHED", null, null,
                new org.pangrova.query.api.journal.QueryTerminalOutcome(
                        org.pangrova.common.enums.ResultDisposition.UNAVAILABLE, null, null));
        journal.appendOwnedTerminalSync(terminal, owner);
        assertThat(journal.confirmJoinedResultDrains(owner)).isEqualTo(RecoveredTaskDrainOutcome.CONFIRMED);
    }

    private static byte[] adaptiveResultIntent(ExecutionAnchor owner, TaskStateEvent result) throws Exception {
        var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.parseFrom(result.issuance().admissionSeal());
        var part = new org.pangrova.protocol.catalog.OriginalResultReadIntent.PartitionIntent(
                0, result.issuance().drainIdentity().attemptSha256(), seal.getDeadlineEpochMs(),
                List.of("same-original-compute-output"));
        return new org.pangrova.protocol.catalog.OriginalResultReadIntent(
                owner.executionId(), owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(),
                2, List.of(part)).encode();
    }

    private static void assertAdaptiveExitCohort(DataSource db, ExecutionAnchor claim,
            org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent intent, boolean complete) throws Exception {
        try (var connection = db.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(!JournalRecoveredResultDrainSql.successfulAdaptiveExitRows(connection, claim, intent).isEmpty())
                    .isEqualTo(complete);
            connection.rollback();
        }
    }

    private static byte[] assertExactProspectiveComputeIssuance(ExecutionAnchor owner, byte[] layoutBytes)
            throws Exception {
        var layout = org.pangrova.protocol.shuffle.codec.OriginalAdaptiveLayoutHeader.inspect(layoutBytes);
        var producers = org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum.forContiguousPartitions(
                owner.executionId(), layout.computeStage(), 1, 1);
        String allocation = "same-original-compute-output";
        byte[] registration = CanonicalJsonMapper.writeValueAsBytes(Map.of("graphSha256", layout.graphSha256(),
                "publication", Map.of("queryId", owner.executionId(), "stageId", layout.computeStage(),
                        "generation", 1, "allocationId", allocation),
                "allocation", Map.of("shuffleId", allocation), "issuingOwner", Map.of("ownerId", owner.ownerId(),
                        "ownerIncarnation", owner.ownerIncarnation(), "fencingToken", owner.fencingToken()),
                "partitionCount", 1, "producerCount", 1,
                "producerSetSha256", java.util.HexFormat.of().formatHex(producers)));
        var positive = List.of(resultAttempt(owner, layout.computeStage(), "prospective-compute-part", 0));
        assertThat(JournalOriginalAdaptiveLayoutEvidence.matchesIssuance(owner, layout, 1, registration, positive))
                .isTrue();
        assertThat(JournalOriginalAdaptiveLayoutEvidence.matchesIssuance(owner, layout, 2, registration, positive))
                .isFalse();
        var wrongPartition = List.of(resultAttempt(owner, layout.computeStage(), "wrong-ordinal", 1));
        assertThat(JournalOriginalAdaptiveLayoutEvidence.matchesIssuance(
                owner, layout, 1, registration, wrongPartition)).isFalse();
        return registration;
    }

    private static void assertDurableComputeIssuanceStopsReplan(JdbcExecutionAnchorStore anchors,
            JdbcQueryStateJournal journal, ExecutionAnchor owner, QueryAcceptanceRequest retry, byte[] saved) {
        // Persist the first ordinary cohort without sending any Worker requests. One later partition is untouched.
        int capacity = org.pangrova.persistence.query.api.state.QueryStateJournal.MAX_TASK_ISSUANCE_BATCH;
        var stageCandidates = java.util.stream.IntStream.range(0, capacity + 1)
                .mapToObj(i -> resultAttempt(owner, 1, "adaptive-part-" + i, i)).toList();
        var committed = stageCandidates.subList(0, capacity);
        journal.appendTaskIssuancesSync(committed);
        assertThat(journal.reopenOriginalAdaptiveLayout(owner, "tenant", retry)).isEmpty();
        assertThat(anchors.yield(owner)).isTrue();
        var takeover = anchors.tryAcquire(owner.executionId(), "coordinator", "fourth", LEASE).orElseThrow();
        var toDrain = journal.pendingTaskDrains(takeover, 0);
        assertThat(toDrain).extracting(attempt -> attempt.event().taskId())
                .containsExactlyElementsOf(committed.stream().map(TaskStateEvent::taskId).toList());
        assertThat(journal.retainTaskDrains(takeover, toDrain.stream()
                .map(attempt -> new DrainReceipt(attempt.rowId(), new byte[] {1})).toList())).isTrue();
        var observed = journal.observeLiveReadCheckpoint(takeover, "tenant", retry).orElseThrow();
        assertThat(observed.observedDrain()).isEqualTo(RecoveredTaskDrainOutcome.CONFIRMED);
        assertThat(journal.mayAwaitOriginalAdaptiveRetry(takeover)).isFalse();
        assertThat(journal.reopenOriginalAdaptiveLayout(takeover, "tenant", retry)).isEmpty();
        assertThat(journal.reserveOriginalAdaptiveLayout(takeover, "tenant", retry, observed, saved)).isFalse();
    }

    private static void primeAdaptivePredecessor(JdbcQueryStateJournal journal, ExecutionAnchor owner, UUID event)
            throws Exception {
        String graph = "b".repeat(64);
        var checkpoint = CanonicalJsonMapper.writeValueAsBytes(Map.of(
                "graphSha256", graph, "resultStage", 2, "resultPartitions", 1, "resultProducers", List.of(1),
                "adaptivePolicy", Map.of("enabled", true)));
        var registered = CanonicalJsonMapper.writeValueAsBytes(Map.of("graphSha256", graph, "publication",
                Map.of("queryId", owner.executionId(), "stageId", 0, "generation", 1, "allocationId", "frozen-input")));
        var committed = CanonicalJsonMapper.writeValueAsBytes(Map.of(
                "contentSha256", "c".repeat(64), "wireSha256", "d".repeat(64)));
        assertThat(journal.freezeLiveReadCheckpoint(owner, event, checkpoint)).isTrue();
        assertThat(journal.recordOriginalShuffle(owner, event, 0, 1, registered, null)).isTrue();
        issue(journal, owner);
        assertThat(journal.recordOriginalShuffle(owner, event, 0, 1, registered, committed)).isTrue();
    }

    private static byte[] adaptiveProposal(UUID event, QueryAcceptanceRequest retry, String compute) throws Exception {
        return CanonicalJsonMapper.writeValueAsBytes(Map.of(
                "admission", event.toString(), "graphSha256", "b".repeat(64), "requestSha256", retry.requestFingerprint(),
                "computeStage", 1, "computeSha256", compute, "terminalStage", 2, "originalPartitions", 4,
                "optimizer", Map.of("enabled", true), "consumers", List.of(Map.of(
                        "partitions", Map.of("startInclusive", 0, "endExclusive", 4, "totalBytes", 10),
                        "ranges", List.of())),
                "inputs", List.of(Map.of("exchange", "hash-input", "producerStage", 0, "generation", 1,
                        "allocation", "frozen-input", "receiptSha256", "f".repeat(64),
                        "originalContentSha256", "c".repeat(64), "originalWireSha256", "d".repeat(64)))));
    }

    private static byte[] electAdaptiveProposal(JdbcQueryStateJournal journal, ExecutionAnchor next,
            QueryAcceptanceRequest retry, Checkpoint observed, byte[] first, byte[] second) throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        var start = new java.util.concurrent.CountDownLatch(1);
        try {
            var one = executor.submit(() -> {
                start.await();
                return journal.reserveOriginalAdaptiveLayout(next, "tenant", retry, observed, first);
            });
            var two = executor.submit(() -> {
                start.await();
                return journal.reserveOriginalAdaptiveLayout(next, "tenant", retry, observed, second);
            });
            start.countDown();
            boolean won = one.get(10, TimeUnit.SECONDS);
            assertThat(two.get(10, TimeUnit.SECONDS)).isNotEqualTo(won);
            return won ? first : second;
        } finally {
            executor.shutdownNow();
        }
    }

    private static byte[] adaptiveReservationBytes(DataSource db, ExecutionAnchor claim, UUID event) throws Exception {
        try (var connection = db.getConnection(); var read = connection.prepareStatement("""
                SELECT original_adaptive_compute_layout, original_result_read_intent FROM query_state_journal
                WHERE query_id = ? AND event_id = ? AND state = 'QUEUED'
                """)) {
            read.setString(1, claim.executionId());
            read.setObject(2, event);
            try (var row = read.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBytes(2)).isNull();
                return row.getBytes(1);
            }
        }
    }

    private static void verifyResultRetirement(DataSource db, JdbcQueryStateJournal journal,
            ExecutionAnchor predecessor, ExecutionAnchor claim, TaskStateEvent result) throws Exception {
        assertThat(journal.confirmJoinedResultDrains(claim)).isEqualTo(RecoveredTaskDrainOutcome.PENDING_RECEIPTS);
        assertThat(journal.latestQueryEvent(claim.executionId()).orElseThrow().state()).isEqualTo("QUEUED");
        var terminal = new org.pangrova.query.api.journal.QueryStateEvent(
                JournalEventContext.create(System.currentTimeMillis(), claim.ownerId()), claim.executionId(),
                null, null, "FINISHED", null, null,
                new org.pangrova.query.api.journal.QueryTerminalOutcome(
                        org.pangrova.common.enums.ResultDisposition.UNAVAILABLE, null, null));
        journal.appendOwnedTerminalSync(terminal, claim);
        assertThat(journal.confirmJoinedResultDrains(claim)).isEqualTo(RecoveredTaskDrainOutcome.PENDING_RECEIPTS);
        verifyCurrentResultExit(db, journal, claim, result);
        assertThat(journal.confirmRecoveredTaskDrains(claim)).isEqualTo(RecoveredTaskDrainOutcome.MISSING_ISSUANCE);
        assertThat(journal.confirmJoinedResultDrains(predecessor)).isEqualTo(RecoveredTaskDrainOutcome.LOST_CLAIM);
        assertThat(journal.confirmJoinedResultDrains(claim)).isEqualTo(RecoveredTaskDrainOutcome.CONFIRMED);
        assertThat(journal.confirmJoinedResultDrains(claim)).isEqualTo(RecoveredTaskDrainOutcome.CONFIRMED);
        assertThat(journal.latestQueryEvent(claim.executionId())).contains(terminal);
    }

    private static void verifyCurrentResultExit(DataSource db, JdbcQueryStateJournal journal, ExecutionAnchor claim,
            TaskStateEvent result) throws Exception {
        var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.parseFrom(result.issuance().admissionSeal());
        var actual = org.pangrova.protocol.v2.TaskReport.newBuilder().setAttempt(seal.getAttempt())
                .setState(org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(org.pangrova.protocol.v2.ExecutionDrainState
                        .EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .build();
        String digest = result.issuance().drainIdentity().attemptSha256();
        var changedAttempt = actual.toBuilder().setAttempt(actual.getAttempt().toBuilder().setPartitionId(1)).build();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> journal.retainJoinedResultExit(
                claim.executionId(), result.taskId(), claim.ownerIncarnation(), claim.fencingToken(), digest,
                changedAttempt.toByteArray())).isInstanceOf(IllegalArgumentException.class);
        for (int count = 0; count < 2; count++) {
            assertThat(journal.retainJoinedResultExit(claim.executionId(), result.taskId(), claim.ownerIncarnation(),
                    claim.fencingToken(), digest, actual.toByteArray())).isTrue();
        }
        var changed = actual.toBuilder().setState(org.pangrova.protocol.v2.TaskState.TASK_STATE_CANCELLED).build();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> journal.retainJoinedResultExit(
                claim.executionId(), result.taskId(), claim.ownerIncarnation(), claim.fencingToken(), digest,
                changed.toByteArray())).isInstanceOf(IllegalArgumentException.class);
        try (var connection = db.getConnection(); var selected = connection.prepareStatement("""
                SELECT recovery_drain_receipt FROM task_state_journal WHERE query_id = ? AND task_id = ?
                """)) {
            selected.setString(1, claim.executionId());
            selected.setString(2, result.taskId());
            try (var row = selected.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBytes(1)).isEqualTo(actual.toByteArray());
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static void verifyOriginalReadIntent(JdbcQueryStateJournal journal, ExecutionAnchor next,
            QueryAcceptanceRequest retry,
            org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint beforeDrain,
            org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint original,
            TaskStateEvent exactTask) throws Exception {
        var partition = new org.pangrova.protocol.catalog.OriginalResultReadIntent.PartitionIntent(
                0, exactTask.issuance().drainIdentity().attemptSha256(), next.expiresAt().minusSeconds(2).toEpochMilli(),
                List.of("original-shuffle"));
        var intent = new org.pangrova.protocol.catalog.OriginalResultReadIntent(
                next.executionId(), next.ownerId(), next.ownerIncarnation(), next.fencingToken(),
                1, List.of(partition));
        assertThat(journal.prepareRecoveredReadIntent(next, "tenant", retry, beforeDrain, intent.encode()))
                .isFalse();
        var outside = new org.pangrova.protocol.catalog.OriginalResultReadIntent.PartitionIntent(
                0, partition.attemptSha256(), partition.deadlineEpochMs(), List.of("different-shuffle"));
        var outsideIntent = new org.pangrova.protocol.catalog.OriginalResultReadIntent(
                next.executionId(), next.ownerId(), next.ownerIncarnation(), next.fencingToken(),
                1, List.of(outside));
        assertThat(journal.prepareRecoveredReadIntent(next, "tenant", retry, original, outsideIntent.encode()))
                .isFalse();
        assertThat(journal.prepareRecoveredReadIntent(next, "tenant", retry, original, intent.encode())).isTrue();
        assertThat(journal.prepareRecoveredReadIntent(next, "tenant", retry, original, intent.encode())).isTrue();
        var changedAttempt = new org.pangrova.protocol.catalog.OriginalResultReadIntent.PartitionIntent(
                0, "b".repeat(64), partition.deadlineEpochMs(), partition.allocations());
        var changedIntent = new org.pangrova.protocol.catalog.OriginalResultReadIntent(
                next.executionId(), next.ownerId(), next.ownerIncarnation(), next.fencingToken(),
                1, List.of(changedAttempt));
        assertThat(journal.prepareRecoveredReadIntent(next, "tenant", retry, original, changedIntent.encode()))
                .isFalse();
    }

    private static TaskStateEvent resultAttempt(ExecutionAnchor owner, int stage, String task) {
        return resultAttempt(owner, stage, task, 0);
    }

    private static TaskStateEvent resultAttempt(ExecutionAnchor owner, int stage, String task, int partition) {
        var context = JournalEventContext.create(105, owner.ownerId());
        var execution = org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                .setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                .setFencingToken(owner.fencingToken()).build();
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId())
                .setStageId(stage).setPartitionId(partition).setTaskId(task).setPlanEpoch(1).setFencingToken(1)
                .setControlEpoch(1).setExecutionOwner(execution)
                .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
        var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.newBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(owner.expiresAt().minusSeconds(2).toEpochMilli())
                .setCanonicalRequestChecksum(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[] {1}))
                .build();
        var issuance = new TaskIssuance("fixture", 2000, owner.ownerIncarnation(), owner.fencingToken(),
                seal.toByteArray(), null, null, new TaskIssuance.DrainIdentity(
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(attempt.toByteArray()), true));
        return new TaskStateEvent(context, owner.executionId(), task, "worker", "SCHEDULED", stage, 0, issuance);
    }

    private static boolean checkpointWaitsOnIssuer(DataSource db) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM pg_stat_activity
                    WHERE application_name = 'live-read-checkpoint-race' AND wait_event_type = 'Lock')
                """); var row = statement.executeQuery()) {
            return row.next() && row.getBoolean(1);
        }
    }

    private static UUID accept(JdbcQueryStateJournal journal, ExecutionAnchor owner, String key) {
        var context = JournalEventContext.create(101, owner.ownerId());
        var request = new QueryAcceptanceRequest("reader", key, "e".repeat(64));
        var receipt = QueryAcceptance.pending(request, owner.executionId(), QueryAcceptance.DEFAULT_RETENTION_MS);
        var session = CanonicalJsonMapper.writeValueAsStringUnchecked(
                new JournalSessionPayload(owner.executionId(), "tenant", "reader"));
        var event = new QueryStateEvent(context, owner.executionId(), "SELECT 1", session, "QUEUED", null, receipt);
        assertThat(journal.acceptFencedQuerySync(event, owner).newExecution()).isTrue();
        return context.eventId();
    }

    private static void issue(JdbcQueryStateJournal journal, ExecutionAnchor owner) {
        journal.appendTaskIssuancesSync(List.of(issued(owner)));
    }

    private static TaskStateEvent issued(ExecutionAnchor owner) {
        var context = JournalEventContext.create(102, owner.ownerId());
        var issuance = new TaskIssuance("fixture", 2000, owner.ownerIncarnation(), owner.fencingToken(),
                new byte[] {10});
        return new TaskStateEvent(context, owner.executionId(), "original-task", "worker", "SCHEDULED", 0, 0,
                issuance);
    }

}
