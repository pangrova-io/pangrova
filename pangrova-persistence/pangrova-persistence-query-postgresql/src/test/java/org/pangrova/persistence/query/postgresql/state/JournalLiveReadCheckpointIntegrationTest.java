package org.pangrova.persistence.query.postgresql.state;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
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
        var context = JournalEventContext.create(105, owner.ownerId());
        var execution = org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                .setOwnerId(owner.ownerId()).setOwnerIncarnation(owner.ownerIncarnation())
                .setFencingToken(owner.fencingToken()).build();
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId())
                .setStageId(stage).setPartitionId(0).setTaskId(task).setPlanEpoch(1).setFencingToken(1)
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
