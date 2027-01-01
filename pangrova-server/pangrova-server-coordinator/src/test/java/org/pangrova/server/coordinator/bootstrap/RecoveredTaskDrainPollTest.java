package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.server.coordinator.bootstrap.enums.ReadContinuationOutcome;

import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.stream.LongStream;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskStateEvent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import org.pangrova.server.coordinator.bootstrap.enums.CompactionVisit;

class RecoveredTaskDrainPollTest {
    @Test
    void pendingAttemptDoesNotBlockLaterPagesAndRetriesWithoutReplayingRetainedReceipts() {
        var journal = new RecordingJournal();
        var deadline = Instant.EPOCH.plusSeconds(60);
        var claim = new ExecutionAnchor("execution", "successor", "incarnation", 2, Instant.EPOCH, deadline);
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        var observed = new ConcurrentLinkedQueue<String>();
        var next = TaskReport.newBuilder()
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        try (var poll = new RecoveredTaskDrainPoll(journal, event -> {
            boolean pending = event.taskId().equals("1") && !observed.contains("1");
            observed.add(event.taskId());
            return CompletableFuture.completedFuture(pending
                    ? SchedulerCancelResult.pending() : SchedulerCancelResult.drained(next));
        }, anchor -> true, executor, 25)) {
            poll.start(scheduler);
            poll.track(List.of(claim));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(journal.retained).hasSize(RecoveredTaskDrainJournal.PAGE_SIZE + 1));
            assertThat(journal.cursors).containsExactly(0L, (long) RecoveredTaskDrainJournal.PAGE_SIZE, 0L);
            assertThat(journal.batchSizes).containsExactly(RecoveredTaskDrainJournal.PAGE_SIZE - 1, 1, 1);
            assertThat(observed).endsWith(Integer.toString(RecoveredTaskDrainJournal.PAGE_SIZE + 1), "1");
        } finally {
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void failedAttemptDoesNotDiscardOtherReceiptsOrPreventLaterPages() {
        var journal = new RecordingJournal();
        var claim = new ExecutionAnchor("execution", "successor", "incarnation", 2, Instant.EPOCH,
                Instant.EPOCH.plusSeconds(60));
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        var receipt = TaskReport.newBuilder()
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        try (var poll = new RecoveredTaskDrainPoll(journal, event -> {
            if (event.taskId().equals("1")) throw new IllegalStateException("control request unavailable");
            if (event.taskId().equals("2")) return CompletableFuture.failedFuture(
                    new IllegalStateException("control response unavailable"));
            if (event.taskId().equals("3")) throw new NoClassDefFoundError("Worker transport unavailable");
            return CompletableFuture.completedFuture(SchedulerCancelResult.drained(receipt));
        }, anchor -> true, executor, 25)) {
            poll.start(scheduler);
            poll.track(List.of(claim));
            await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                    assertThat(journal.retained).hasSize(RecoveredTaskDrainJournal.PAGE_SIZE - 2));
            assertThat(journal.retained).doesNotContain(1L, 2L, 3L)
                    .contains((long) RecoveredTaskDrainJournal.PAGE_SIZE + 1);
        } finally {
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void observerFailureCannotDiscardIndependentlyVerifiedPeersInTheSameOrLaterPage() {
        var journal = new RecordingJournal();
        var claim = claim("execution", 2);
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        var allowOriginal = new java.util.concurrent.atomic.AtomicBoolean();
        var observed = new ConcurrentLinkedQueue<String>();
        var retire = new CompletableFuture<ExecutionAnchor>();
        try (var poll = new RecoveredTaskDrainPoll(journal, event -> {
            observed.add(event.taskId());
            return CompletableFuture.completedFuture(SchedulerCancelResult.drained(TaskReport.newBuilder()
                    .setAttempt(org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setTaskId(event.taskId()))
                    .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                    .build()));
        }, anchor -> {
            retire.complete(anchor);
            return true;
        }, executor, 25, proof -> {
            if (proof.getAttempt().getTaskId().equals("1") && !allowOriginal.get()) {
                throw new IllegalStateException("Original attempt observer unavailable");
            }
        })) {
            poll.start(scheduler);
            poll.track(List.of(claim));
            await().atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                    assertThat(journal.retained).hasSize(RecoveredTaskDrainJournal.PAGE_SIZE));
            assertThat(journal.retained).doesNotContain(1L)
                    .contains(2L, (long) RecoveredTaskDrainJournal.PAGE_SIZE + 1);
            assertThat(retire).isNotDone();
            allowOriginal.set(true);
            await().atMost(Duration.ofSeconds(3)).until(retire::isDone);
            assertThat(retire.join()).isEqualTo(claim);
            assertThat(journal.retained).hasSize(RecoveredTaskDrainJournal.PAGE_SIZE + 1).contains(1L);
            assertThat(observed.stream().filter("2"::equals).count()).isOne();
        } finally {
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void awaitingWorkerIoLeavesOneCleanupThreadFreeForOtherQueriesAndLimitsFanout() {
        int limit = RecoveredTaskDrainPoll.MAX_IN_FLIGHT_PAGES;
        var claims = java.util.stream.IntStream.rangeClosed(0, limit)
                .mapToObj(index -> claim("query-" + index, 2)).toList();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        var journal = new SingleAttemptJournal();
        var slowReplies = new ConcurrentHashMap<String, CompletableFuture<SchedulerCancelResult>>();
        var receipt = SchedulerCancelResult.drained(TaskReport.newBuilder()
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build());
        var poll = new RecoveredTaskDrainPoll(journal, event -> {
            if (event.queryId().equals("query-" + limit)) return CompletableFuture.completedFuture(receipt);
            return slowReplies.computeIfAbsent(event.queryId(), ignored -> new CompletableFuture<>());
        }, anchor -> true, executor, 25);
        try {
            poll.start(scheduler);
            poll.track(claims);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(slowReplies).hasSize(limit));
            assertThat(journal.read).hasSize(limit).doesNotContain(claims.get(limit));
            int freeSlot = limit - 1;
            slowReplies.get("query-" + freeSlot).complete(receipt);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(journal.retained).contains(claims.get(freeSlot), claims.get(limit)));
            assertThat(slowReplies.get("query-0")).isNotDone();
            assertThat(journal.retained).doesNotContain(claims.get(0));
        } finally {
            slowReplies.values().forEach(reply -> reply.complete(receipt));
            poll.close();
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void requiredDrainObserverMustSucceedBeforeJournalReceiptAndRetirement() {
        var claim = claim("training-read", 2);
        var journal = new SingleAttemptJournal();
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var secondEntered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var retired = new CompletableFuture<Void>();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        var receipt = TaskReport.newBuilder()
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        try (var poll = new RecoveredTaskDrainPoll(journal,
                event -> CompletableFuture.completedFuture(SchedulerCancelResult.drained(receipt)),
                anchor -> {
                    retired.complete(null);
                    return true;
                }, executor, 25, proof -> {
                    assertThat(proof).isEqualTo(receipt);
                    if (attempts.incrementAndGet() == 1) throw new IllegalStateException("lease store unavailable");
                    secondEntered.complete(null);
                    release.join();
                })) {
            poll.start(scheduler);
            poll.track(List.of(claim));
            await().atMost(Duration.ofSeconds(5)).until(secondEntered::isDone);
            assertThat(journal.retained).isEmpty();
            assertThat(retired).isNotDone();
            release.complete(null);
            await().atMost(Duration.ofSeconds(5)).until(retired::isDone);
            assertThat(journal.retained).containsExactly(claim);
            assertThat(attempts.get()).isEqualTo(2);
        } finally {
            release.complete(null);
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void newerClaimQueuesBehindOnlyItsOwnInFlightPage() {
        var older = claim("same-query", 2);
        var newer = claim("same-query", 3);
        var journal = new SingleAttemptJournal();
        var requested = new CompletableFuture<Void>();
        var blockedReply = new CompletableFuture<SchedulerCancelResult>();
        var receipt = SchedulerCancelResult.drained(TaskReport.newBuilder()
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build());
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        var poll = new RecoveredTaskDrainPoll(journal, event -> {
            if (event.taskId().equals("2")) {
                requested.complete(null);
                return blockedReply;
            }
            return CompletableFuture.completedFuture(receipt);
        }, anchor -> true, executor, 25);
        try {
            poll.start(scheduler);
            poll.track(List.of(older));
            await().atMost(Duration.ofSeconds(5)).until(requested::isDone);
            poll.track(List.of(older, newer, claim("independent", 4)));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(journal.retained).containsExactly(claim("independent", 4)));
            assertThat(journal.read).doesNotContain(newer);
            blockedReply.complete(SchedulerCancelResult.pending());
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(journal.retained).contains(newer));
            assertThat(journal.read).filteredOn(older::equals).hasSize(1);
        } finally {
            blockedReply.complete(receipt);
            poll.close();
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void formatTerminalDecisionUsesTheExistingBoundedOwnerWithoutASecondWorkerRequest() {
        var original = claim("prepared-compaction", 4);
        var ordinary = claim("ordinary-query", 5);
        var journal = new SingleAttemptJournal();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        var visited = new CompletableFuture<ExecutionAnchor>();
        var retired = new CompletableFuture<ExecutionAnchor>();
        var receipt = TaskReport.newBuilder()
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
        try (var poll = new RecoveredTaskDrainPoll(journal, event -> {
            assertThat(event.queryId()).isEqualTo(ordinary.executionId());
            return CompletableFuture.completedFuture(SchedulerCancelResult.drained(receipt));
        }, anchor -> {
            assertThat(anchor).isEqualTo(ordinary);
            retired.complete(anchor);
            return true;
        }, executor, 25)) {
            poll.installCompactionRecovery(new RecoveredTaskDrainPoll.CompactionRecovery() {
                @Override public CompactionVisit visit(ExecutionAnchor claim) {
                    if (!original.equals(claim)) return CompactionVisit.OTHER;
                    // Routing-only test; the format/PG terminal proof is independently verified.
                    visited.complete(claim);
                    return CompactionVisit.RETIRED;
                }
                @Override public void defer(ExecutionAnchor claim) {
                    throw new AssertionError("Terminal route was already completed");
                }
            });
            poll.start(scheduler);
            poll.track(List.of(original, ordinary));
            await().atMost(Duration.ofSeconds(5)).until(visited::isDone);
            await().atMost(Duration.ofSeconds(5)).until(retired::isDone);
            assertThat(visited.join()).isEqualTo(original);
            assertThat(retired.join()).isEqualTo(ordinary);
            assertThat(journal.read).containsExactly(ordinary);
        } finally {
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void pendingFormatWithoutSqlEvidenceRetainsDrainThenYieldsWithoutRetiring() {
        var original = claim("partial-compaction", 5);
        var journal = new SingleAttemptJournal(RecoveredTaskDrainOutcome.NO_SQL_EVIDENCE);
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        var deferred = new CompletableFuture<ExecutionAnchor>();
        var receipt = TaskReport.newBuilder()
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
        try (var poll = new RecoveredTaskDrainPoll(journal,
                event -> CompletableFuture.completedFuture(SchedulerCancelResult.drained(receipt)), anchor -> {
                    throw new AssertionError("Incomplete original must not retire");
                }, executor, 25)) {
            poll.installCompactionRecovery(new RecoveredTaskDrainPoll.CompactionRecovery() {
                @Override public CompactionVisit visit(ExecutionAnchor claim) {
                    if (!original.equals(claim)) return CompactionVisit.OTHER;
                    return CompactionVisit.COLLECT_DRAINS;
                }
                @Override public void defer(ExecutionAnchor claim) { deferred.complete(claim); }
            });
            poll.start(scheduler);
            poll.track(List.of(original));
            await().atMost(Duration.ofSeconds(5)).until(deferred::isDone);
            assertThat(deferred.join()).isEqualTo(original);
            assertThat(journal.retained).containsExactly(original);
        } finally {
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void freshlyAuthenticatedOfferIsDeliveredOnlyToItsTrackedClaimAfterReceipts() {
        var journal = new SingleAttemptJournal();
        var now = Instant.now();
        var claim = new ExecutionAnchor("resumed-sql", "successor", "incarnation", 2, now, now.plusSeconds(60));
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        var continued = new CompletableFuture<ExecutionAnchor>();
        var receipt = TaskReport.newBuilder()
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        var request = new org.pangrova.query.api.journal.QueryAcceptanceRequest(
                "reader", "a".repeat(64), "b".repeat(64));
        var retry = new org.pangrova.query.runtime.QueryManager.OrdinaryQueryRetry(
                org.pangrova.query.api.journal.QueryAcceptance.pending(request, claim.executionId(), 1000),
                request, "SELECT 1", null);
        try (var poll = new RecoveredTaskDrainPoll(journal,
                event -> CompletableFuture.completedFuture(SchedulerCancelResult.drained(receipt)), anchor -> {
                    throw new AssertionError("An accepted SQL continuation must not run terminal retirement");
                }, executor, 25)) {
            poll.installOrdinaryContinuation((current, fresh) -> {
                assertThat(fresh).isSameAs(retry);
                assertThat(journal.retained).containsExactly(claim);
                continued.complete(current);
                return ReadContinuationOutcome.STARTED;
            });
            assertThat(poll.offerOrdinaryRetry(retry)).isFalse();
            var unrelated = new ExecutionAnchor("other", "successor", "incarnation", 2, now, now.plusSeconds(60));
            assertThat(poll.offerOrdinaryRetry(unrelated, retry)).isFalse();
            poll.start(scheduler);
            assertThat(poll.offerOrdinaryRetry(claim, retry)).isTrue();
            await().atMost(Duration.ofSeconds(5)).until(continued::isDone);
            assertThat(continued.join()).isEqualTo(claim);
        } finally {
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void renewedOriginalRetryKeepsTheSingleOutstandingWorkerLookupAndRejectsChangedGrants() {
        var journal = new SingleAttemptJournal();
        var now = Instant.now();
        var acquired = now.minusSeconds(30);
        var original = new ExecutionAnchor("single", "successor", "process", 7, acquired, now.minusSeconds(1));
        var renewed = new ExecutionAnchor("single", "successor", "process", 7, acquired, now.plusSeconds(60));
        var request = new org.pangrova.query.api.journal.QueryAcceptanceRequest(
                "reader", "a".repeat(64), "b".repeat(64));
        var retry = new org.pangrova.query.runtime.QueryManager.OrdinaryQueryRetry(
                org.pangrova.query.api.journal.QueryAcceptance.pending(request, original.executionId(), 1000),
                request, "SELECT count(*), sum(payload) FROM t", null);
        var lookup = new CompletableFuture<SchedulerCancelResult>();
        var continued = new CompletableFuture<ExecutionAnchor>();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        try (var poll = new RecoveredTaskDrainPoll(journal, event -> lookup, anchor -> {
            throw new AssertionError("A pending original continuation cannot retire");
        }, executor, 25)) {
            poll.installOrdinaryContinuation((claim, offered) -> {
                assertThat(offered).isSameAs(retry);
                continued.complete(claim);
                return ReadContinuationOutcome.STARTED;
            });
            poll.start(scheduler);
            poll.track(List.of(original));
            await().atMost(Duration.ofSeconds(5)).until(() -> !journal.read.isEmpty());
            assertThat(poll.offerOrdinaryRetry(original, retry)).isFalse();
            assertThat(poll.offerOrdinaryRetry(new ExecutionAnchor("single", "successor", "other", 7,
                    acquired, now.plusSeconds(60)), retry)).isFalse();
            assertThat(poll.offerOrdinaryRetry(new ExecutionAnchor("single", "successor", "process", 7,
                    now, now.plusSeconds(60)), retry)).isFalse();
            assertThat(poll.offerOrdinaryRetry(renewed, retry)).isTrue();
            assertThat(poll.offerOrdinaryRetry(new ExecutionAnchor("single", "successor", "process", 7,
                    acquired, now.plusSeconds(5)), retry)).isFalse();
            poll.track(List.of(original));
            assertThat(continued).isNotDone();
            assertThat(journal.retained).isEmpty();
            lookup.complete(SchedulerCancelResult.drained(TaskReport.newBuilder()
                    .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build()));
            await().atMost(Duration.ofSeconds(5)).until(continued::isDone);
            assertThat(continued.join()).isEqualTo(renewed);
            assertThat(journal.retained).containsExactly(renewed);
            assertThat(journal.read).containsExactly(original);
        } finally {
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void eligibleOrdinaryReadWaitsForAnAuthenticatedRetryAfterItsFirstDrainSweep() {
        var journal = new SingleAttemptJournal();
        var now = Instant.now();
        var claim = new ExecutionAnchor("late-http-retry", "successor", "incarnation", 2, now, now.plusSeconds(60));
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var executor = Executors.newSingleThreadExecutor();
        var eligible = new CompletableFuture<Void>();
        var continued = new CompletableFuture<Void>();
        var receipt = TaskReport.newBuilder()
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED).build();
        var request = new org.pangrova.query.api.journal.QueryAcceptanceRequest(
                "reader", "a".repeat(64), "b".repeat(64));
        var retry = new org.pangrova.query.runtime.QueryManager.OrdinaryQueryRetry(
                org.pangrova.query.api.journal.QueryAcceptance.pending(request, claim.executionId(), 1000),
                request, "SELECT 1", null);
        try (var poll = new RecoveredTaskDrainPoll(journal,
                event -> CompletableFuture.completedFuture(SchedulerCancelResult.drained(receipt)), anchor -> {
                    throw new AssertionError("The prompt authenticated retry owns the terminal decision");
                }, executor, 25)) {
            poll.installOrdinaryContinuation(new RecoveredTaskDrainPoll.OrdinaryReadContinuation() {
                @Override public boolean mayAwaitRetry(ExecutionAnchor current) {
                    assertThat(current).isEqualTo(claim);
                    assertThat(journal.retained).containsExactly(claim);
                    eligible.complete(null);
                    return true;
                }

                @Override public ReadContinuationOutcome visit(ExecutionAnchor current,
                        org.pangrova.query.runtime.QueryManager.OrdinaryQueryRetry fresh) {
                    assertThat(current).isEqualTo(claim);
                    assertThat(fresh).isSameAs(retry);
                    continued.complete(null);
                    return ReadContinuationOutcome.STARTED;
                }
            });
            poll.track(List.of(claim));
            poll.start(scheduler);
            await().atMost(Duration.ofSeconds(5)).until(eligible::isDone);
            assertThat(poll.offerOrdinaryRetry(retry)).isTrue();
            await().atMost(Duration.ofSeconds(5)).until(continued::isDone);
        } finally {
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    private static ExecutionAnchor claim(String executionId, long token) {
        return new ExecutionAnchor(executionId, "successor", "incarnation", token, Instant.EPOCH,
                Instant.EPOCH.plusSeconds(60));
    }

    private static final class SingleAttemptJournal implements RecoveredTaskDrainJournal {
        private final ConcurrentLinkedQueue<ExecutionAnchor> read = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<ExecutionAnchor> retained = new ConcurrentLinkedQueue<>();
        private final RecoveredTaskDrainOutcome outcome;

        private SingleAttemptJournal() { this(RecoveredTaskDrainOutcome.CONFIRMED); }

        private SingleAttemptJournal(RecoveredTaskDrainOutcome outcome) { this.outcome = outcome; }

        @Override
        public Set<String> observedRecoveryExecutions(Set<String> executions) { return executions; }

        @Override
        public List<IssuedAttempt> pendingTaskDrains(ExecutionAnchor claim, long afterRowId) {
            read.add(claim);
            return List.of(new IssuedAttempt(1, new TaskStateEvent(JournalEventContext.create(1, "owner"),
                    claim.executionId(), Long.toString(claim.fencingToken()), "worker", "SCHEDULED", 0, 0)));
        }

        @Override
        public RecoveredTaskDrainOutcome confirmRecoveredTaskDrains(ExecutionAnchor claim) { return outcome; }

        @Override
        public boolean retainTaskDrains(ExecutionAnchor claim, List<DrainReceipt> receipts) {
            retained.add(claim);
            return true;
        }
    }

    private static final class RecordingJournal implements RecoveredTaskDrainJournal {
        private final Set<Long> retained = ConcurrentHashMap.newKeySet();
        private final ConcurrentLinkedQueue<Long> cursors = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<Integer> batchSizes = new ConcurrentLinkedQueue<>();

        @Override
        public Set<String> observedRecoveryExecutions(Set<String> executions) { return executions; }

        @Override
        public List<IssuedAttempt> pendingTaskDrains(ExecutionAnchor claim, long afterRowId) {
            cursors.add(afterRowId);
            return LongStream.rangeClosed(afterRowId + 1, PAGE_SIZE + 1)
                    .filter(id -> !retained.contains(id))
                    .limit(PAGE_SIZE)
                    .mapToObj(id -> new IssuedAttempt(id, new TaskStateEvent(JournalEventContext.create(1, "owner"),
                            claim.executionId(), Long.toString(id), "worker", "SCHEDULED", 0, 0)))
                    .toList();
        }

        @Override
        public RecoveredTaskDrainOutcome confirmRecoveredTaskDrains(ExecutionAnchor claim) { return RecoveredTaskDrainOutcome.CONFIRMED; }

        @Override
        public boolean retainTaskDrains(ExecutionAnchor claim, List<DrainReceipt> receipts) {
            batchSizes.add(receipts.size());
            receipts.forEach(receipt -> retained.add(receipt.rowId()));
            return true;
        }
    }
}
