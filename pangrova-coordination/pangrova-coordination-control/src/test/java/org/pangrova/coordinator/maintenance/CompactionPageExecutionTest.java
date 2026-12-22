package org.pangrova.coordinator.maintenance;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.table.api.maintenance.CompactionWorkStatistics;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import org.pangrova.coordinator.query.statement.CompactionPageExecution;

class CompactionPageExecutionTest {
    private static final CompactionPlan PLAN = new CompactionPlan(
            new ConnectorMaintenanceRun(id("table"), id("run"), "leader", 1, "snapshot"),
            new TableIdentity("iceberg", "format-table", "file:///warehouse/events", "schema"),
            TableVersionToken.of("iceberg", "snapshot"), hash("plan"),
            new CompactionPlan.Budget(2, 256, 4, 1_024L, 128L, 4, 2_048L));
    private static final CompactionPlanPage.Cursor FIRST = CompactionPlanPage.Cursor.start(PLAN);
    private static final CompactionPlanPage.Cursor SECOND =
            new CompactionPlanPage.Cursor(PLAN, 2, Optional.of("continuation"));

    @Test
    void settlesEachPageBeforeTheNextAndReplaysTheDurableOutcomeWithoutWork() {
        var fixture = new Fixture();
        var first = fixture.execution().advance(FIRST, fixture::requireAuthority);
        assertThat(first.settled().orElseThrow()).hasSize(2);
        assertThat(first.issued().page().next()).contains(SECOND);
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0");
        var resumed = fixture.execution().advance(FIRST, fixture::requireAuthority);
        assertThat(resumed).isEqualTo(first);
        assertThat(fixture.execution().advance(SECOND, fixture::requireAuthority)
                .issued().page().next()).isEmpty();
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0",
                "issue:2", "stage:2", "settle:2");
        assertThat(fixture.planReads).isEqualTo(2);
        assertThat(fixture.actualStages).isEqualTo(3);
    }

    @Test
    void synchronousPlanWithoutTraversalKeepsOriginalPointCursorRecovery() {
        var fixture = new Fixture();
        var first = new ArrayList<CompactionPageAuthority.State>();
        var statistics = fixture.execution().advancePlan(PLAN, fixture::requireAuthority, first::add);
        assertThat(statistics).contains(new CompactionWorkStatistics(2, 3, 6, 1500, 64, 3, 768));
        assertThat(fixture.planReads).isEqualTo(2);
        assertThat(fixture.actualStages).isEqualTo(3);
        var replay = new ArrayList<CompactionPageAuthority.State>();
        assertThat(fixture.execution().advancePlan(PLAN, fixture::requireAuthority, replay::add))
                .isEqualTo(statistics);
        assertThat(replay).containsExactlyElementsOf(first);
        assertThat(fixture.planReads).isEqualTo(2);
        assertThat(fixture.actualStages).isEqualTo(3);
    }

    @Test
    void deferredVisitYieldsOneIssuedPageAndResumesOnlyWhenItsOriginalReceiptsAreAvailable() {
        var fixture = new Fixture();
        var pending = CompactionPageExecution.withDeferredStages(fixture, fixture,
                (issued, requireAuthority) -> Optional.empty());
        assertThat(pending.advanceAvailable(FIRST, fixture::requireAuthority)).isEmpty();
        var exactIssued = fixture.records.get(FIRST).issued();
        assertThat(fixture.records.get(FIRST).settled()).isEmpty();
        assertThat(fixture.records).doesNotContainKey(SECOND);
        assertThat(fixture.events).containsExactly("issue:0");

        var resumed = CompactionPageExecution.withDeferredStages(fixture, fixture,
                (issued, requireAuthority) -> {
                    assertThat(issued).isEqualTo(exactIssued);
                    return Optional.of(fixture.stageOrReplay(issued, requireAuthority));
                });
        var result = resumed.advanceAvailable(FIRST, fixture::requireAuthority).orElseThrow();
        assertThat(result.issued()).isEqualTo(exactIssued);
        assertThat(result.issued().page().next()).contains(SECOND);
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0");
        assertThat(fixture.actualStages).isEqualTo(2);
        assertThat(pending.advanceAvailable(FIRST, fixture::requireAuthority)).contains(result);
    }

    @Test
    void deferredBatchReportsSettledPrefixAndYieldsExactPendingPage() {
        var fixture = new Fixture();
        var deferred = CompactionPageExecution.withDeferredStages(fixture, fixture, (issued, fence) ->
                issued.page().cursor().equals(SECOND) ? Optional.empty()
                        : Optional.of(fixture.stageOrReplay(issued, fence)));
        var firstVisit = deferred.advanceAvailableBatch(FIRST, 8, Duration.ofSeconds(30),
                fixture::requireAuthority);
        assertThat(firstVisit.pending()).isTrue();
        assertThat(firstVisit.next()).contains(SECOND);
        assertThat(firstVisit.completedPages()).isEqualTo(1);
        assertThat(firstVisit.statistics()).contains(new CompactionWorkStatistics(1, 2, 4, 1000, 64, 2, 512));
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0", "issue:2");

        var pending = deferred.advanceAvailableBatch(SECOND, 8, Duration.ofSeconds(30), fixture::requireAuthority);
        assertThat(pending.pending()).isTrue();
        assertThat(pending.completedPages()).isZero();
        assertThat(pending.next()).contains(SECOND);
        assertThat(fixture.actualStages).isEqualTo(2);

        var resumed = CompactionPageExecution.withDeferredStages(fixture, fixture,
                (issued, fence) -> Optional.of(fixture.stageOrReplay(issued, fence)));
        var complete = resumed.advanceAvailableBatch(SECOND, 8, Duration.ofSeconds(30), fixture::requireAuthority);
        assertThat(complete.pending()).isFalse();
        assertThat(complete.next()).isEmpty();
        assertThat(complete.completedPages()).isEqualTo(1);
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0",
                "issue:2", "stage:2", "settle:2");
        assertThat(fixture.actualStages).isEqualTo(3);
    }

    @Test
    void replaysSettledPagesFromOneWindowButRefreshesTheOutstandingAttempt() {
        var fixture = new Fixture();
        var third = new CompactionPlanPage.Cursor(PLAN, 3, Optional.of("continuation-2"));
        fixture.pages.put(SECOND, new CompactionPlanPage(SECOND, List.of(group(2)), Optional.of(third)));
        fixture.pages.put(third, new CompactionPlanPage(third, List.of(group(3)), Optional.empty()));
        fixture.execution().advance(FIRST, fixture::requireAuthority);
        fixture.execution().advance(SECOND, fixture::requireAuthority);
        var outstanding = fixture.issue(fixture.pages.get(third)).issued();
        fixture.pointReads = 0;
        fixture.coalesce = true;
        var replayed = new ArrayList<CompactionPageAuthority.State>();
        var deferred = CompactionPageExecution.withDeferredStages(fixture, fixture, (issued, fence) -> {
            assertThat(issued).isEqualTo(outstanding);
            fence.run();
            return Optional.empty();
        });
        var replay = deferred.advanceAvailableBatch(FIRST, 8, Duration.ofSeconds(30), fixture::requireAuthority,
                replayed::add);

        assertThat(replay.pending()).isTrue();
        assertThat(replay.next()).contains(third);
        assertThat(replay.completedPages()).isEqualTo(2);
        assertThat(replayed).containsExactly(fixture.records.get(FIRST), fixture.records.get(SECOND));
        assertThat(fixture.windowReads).isEqualTo(1);
        assertThat(fixture.pointReads).isEqualTo(1);
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0",
                "issue:2", "stage:2", "settle:2", "issue:3");
    }

    @Test
    void advancesBoundedBatchesAndResumesThroughFreshExecutionWithoutRepeatingWorkerWork() {
        var fixture = new Fixture();
        var third = new CompactionPlanPage.Cursor(PLAN, 3, Optional.of("continuation-2"));
        fixture.pages.put(SECOND, new CompactionPlanPage(SECOND, List.of(group(2)), Optional.of(third)));
        fixture.pages.put(third, new CompactionPlanPage(third, List.of(group(3)), Optional.empty()));

        var firstBatch = fixture.execution().advanceBatch(FIRST, 2, fixture::requireAuthority);
        assertThat(firstBatch.next()).contains(third);
        assertThat(firstBatch.completedPages()).isEqualTo(2);
        assertThat(firstBatch.statistics()).contains(new CompactionWorkStatistics(2, 3, 6, 1500, 64, 3, 768));
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0",
                "issue:2", "stage:2", "settle:2");
        assertThat(fixture.planReads).isEqualTo(2);
        assertThat(fixture.actualStages).isEqualTo(3);

        // A new execution reads exactly the same durable batch after an ordinary caller retry.
        var replay = fixture.execution().advanceBatch(FIRST, 2, fixture::requireAuthority);
        assertThat(replay).isEqualTo(firstBatch);
        assertThat(fixture.planReads).isEqualTo(2);
        assertThat(fixture.actualStages).isEqualTo(3);

        var completed = fixture.execution().advanceBatch(firstBatch.next().orElseThrow(), 2, fixture::requireAuthority);
        assertThat(completed.next()).isEmpty();
        assertThat(completed.completedPages()).isEqualTo(1);
        assertThat(firstBatch.statistics().orElseThrow().plus(completed.statistics().orElseThrow()))
                .isEqualTo(new CompactionWorkStatistics(3, 4, 8, 2000, 64, 4, 1024));
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0",
                "issue:2", "stage:2", "settle:2", "issue:3", "stage:3", "settle:3");
        assertThat(fixture.planReads).isEqualTo(3);
        assertThat(fixture.actualStages).isEqualTo(4);
    }

    @Test
    void yieldsAfterDurablePageSettlementWhenElapsedQuantumIsConsumed() {
        var fixture = new Fixture();
        var third = new CompactionPlanPage.Cursor(PLAN, 3, Optional.of("continuation-2"));
        fixture.pages.put(SECOND, new CompactionPlanPage(SECOND, List.of(group(2)), Optional.of(third)));
        fixture.pages.put(third, new CompactionPlanPage(third, List.of(group(3)), Optional.empty()));
        var clock = new AtomicLong();
        fixture.afterSettlement = () -> clock.addAndGet(4);
        var execution = new CompactionPageExecution(fixture, fixture, fixture, clock::get);

        // Time is consumed by complete Worker stages. The second page must settle before yielding,
        // even though the requested quantum is smaller than the total time of the two stages.
        var partial = execution.advanceBatch(FIRST, 4, Duration.ofNanos(7), fixture::requireAuthority);
        assertThat(partial.completedPages()).isEqualTo(2);
        assertThat(partial.next()).contains(third);
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0",
                "issue:2", "stage:2", "settle:2");
        assertThat(fixture.actualStages).isEqualTo(3);
        assertThat(clock.get()).isEqualTo(8);

        // A fresh scheduler visit may replay the settled prefix faster than the initial visit.
        // It must not invent new attempts or skip the next durably unissued page.
        var resumed = new CompactionPageExecution(fixture, fixture, fixture, clock::get)
                .advanceBatch(FIRST, 4, Duration.ofNanos(7), fixture::requireAuthority);
        assertThat(resumed.next()).isEmpty();
        assertThat(resumed.completedPages()).isEqualTo(3);
        assertThat(fixture.actualStages).isEqualTo(4);
        assertThat(fixture.planReads).isEqualTo(3);
        assertThat(resumed.statistics()).contains(new CompactionWorkStatistics(3, 4, 8, 2000, 64, 4, 1024));
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0",
                "issue:2", "stage:2", "settle:2", "issue:3", "stage:3", "settle:3");
    }

    @Test
    void emptyBatchStopsAfterTheSingleDurablySettledNoWorkPage() {
        var fixture = new Fixture();
        fixture.pages.put(FIRST, new CompactionPlanPage(FIRST, List.of(), Optional.empty()));
        var progress = fixture.execution().advanceBatch(FIRST, 4, fixture::requireAuthority);
        assertThat(progress.next()).isEmpty();
        assertThat(progress.completedPages()).isEqualTo(1);
        assertThat(progress.statistics()).contains(new CompactionWorkStatistics(1, 0, 0, 0, 0, 0, 0));
        assertThat(fixture.events).containsExactly("issue:0", "settle:0");
        assertThat(fixture.actualStages).isZero();
    }

    @Test
    void preservesSettledContinuationForVeryLargeValidInputEstimates() {
        var largePlan = new CompactionPlan(PLAN.run(), PLAN.table(), PLAN.source(), PLAN.fingerprint(),
                new CompactionPlan.Budget(2, 256, 4, Long.MAX_VALUE, 128, 4, 2048));
        var start = CompactionPlanPage.Cursor.start(largePlan);
        var next = new CompactionPlanPage.Cursor(largePlan, 2, Optional.of("large-continuation"));
        var first = new CompactionPlan.Group(0, group(0).scope(), hash("large-input-0"), "large-input-0",
                2, Long.MAX_VALUE / 2 + 1, 64);
        var second = new CompactionPlan.Group(1, group(1).scope(), hash("large-input-1"), "large-input-1",
                2, Long.MAX_VALUE / 2 + 1, 64);
        var fixture = new Fixture();
        fixture.pages.put(start, new CompactionPlanPage(start, List.of(first, second), Optional.of(next)));

        // These are valid individual metadata estimates, but the aggregate exceeds a signed long.
        // The settled cursor remains usable without reporting a wrapped or zero measurement.
        var progress = fixture.execution().advanceBatch(start, 1, fixture::requireAuthority);
        assertThat(progress.next()).contains(next);
        assertThat(progress.completedPages()).isEqualTo(1);
        assertThat(progress.statistics()).isEmpty();
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0");
        assertThat(fixture.actualStages).isEqualTo(2);
    }

    @Test
    void issuanceOwnsAnImmutableCanonicalCopyOfProvidedAttempts() {
        var page = new Fixture().pages.get(FIRST);
        var first = new CompactionStage.Attempt(PLAN, page.groups().get(0), id("attempt-0"));
        var second = new CompactionStage.Attempt(PLAN, page.groups().get(1), id("attempt-1"));
        var supplied = new ArrayList<>(List.of(second, first));
        var issued = new CompactionPageAuthority.Issued(page, supplied);

        supplied.clear();
        assertThat(issued.attempts()).containsExactly(first, second);
    }

    @Test
    void interruptedAdmissionRecoversOriginalAttemptsWithoutReplanning() {
        var fixture = new Fixture();
        fixture.failAfterIssue = true;
        assertThatIllegalStateException().isThrownBy(() ->
                fixture.execution().advance(FIRST, fixture::requireAuthority));
        var original = fixture.records.get(FIRST).issued();
        assertThat(fixture.records.get(FIRST).settled()).isEmpty();
        assertThat(fixture.actualStages).isZero();

        var result = fixture.execution().advance(FIRST, fixture::requireAuthority);
        assertThat(result.issued()).isEqualTo(original);
        assertThat(result.settled().orElseThrow()).hasSize(2);
        assertThat(fixture.planReads).isEqualTo(1);
        assertThat(fixture.actualStages).isEqualTo(2);
    }

    @Test
    void stageAcknowledgementLossPreservesAndReusesTheAlreadyIssuedAttempts() {
        var fixture = new Fixture();
        fixture.failAfterStage = true;
        assertThatIllegalStateException().isThrownBy(() ->
                fixture.execution().advance(FIRST, fixture::requireAuthority));
        var original = fixture.records.get(FIRST).issued();
        assertThat(fixture.records.get(FIRST).settled()).isEmpty();
        assertThat(fixture.actualStages).isEqualTo(2);
        assertThat(fixture.execution().advance(FIRST, fixture::requireAuthority).issued()).isEqualTo(original);
        assertThat(fixture.actualStages).isEqualTo(2);
        assertThat(fixture.planReads).isEqualTo(1);
    }

    @Test
    void stagingSuccessAloneCannotAdvanceBeforeTheSeparateDrainAuthority() {
        var fixture = new Fixture();
        fixture.withholdDrains = true;
        assertThatIllegalStateException().isThrownBy(() ->
                fixture.execution().advance(FIRST, fixture::requireAuthority));
        var outstanding = fixture.records.get(FIRST);
        assertThat(outstanding.settled()).isEmpty();
        assertThat(fixture.staged).hasSize(2);
        fixture.drained.addAll(fixture.staged.keySet());
        var recovered = fixture.execution().advance(FIRST, fixture::requireAuthority);
        assertThat(recovered.issued()).isEqualTo(outstanding.issued());
        assertThat(recovered.settled().orElseThrow()).hasSize(2);
        assertThat(fixture.actualStages).isEqualTo(2);
    }

    @Test
    void settlementAcknowledgementLossRecoversDurablePageWithoutRedispatch() {
        var fixture = new Fixture();
        fixture.failAfterSettlement = true;
        assertThatIllegalStateException().isThrownBy(() ->
                fixture.execution().advance(FIRST, fixture::requireAuthority));
        var stored = fixture.records.get(FIRST);
        assertThat(stored.settled()).isPresent();
        assertThat(fixture.execution().advance(FIRST, fixture::requireAuthority)).isEqualTo(stored);
        assertThat(fixture.events).containsExactly("issue:0", "stage:0", "settle:0");
    }

    @Test
    void emptyPageIsDurablySettledWithoutWorkerDispatch() {
        var fixture = new Fixture();
        fixture.pages.put(FIRST, new CompactionPlanPage(FIRST, List.of(), Optional.empty()));
        var empty = fixture.execution().advance(FIRST, fixture::requireAuthority);
        assertThat(empty.settled()).contains(List.of());
        assertThat(empty.issued().page().next()).isEmpty();
        assertThat(fixture.events).containsExactly("issue:0", "settle:0");
        assertThat(fixture.actualStages).isZero();
    }

    @Test
    void losingTheMaintenanceLeaseKeepsThePreviouslyIssuedPageOutstanding() {
        var fixture = new Fixture();
        fixture.loseLeaseAfterStage = true;
        assertThatIllegalStateException().isThrownBy(() ->
                fixture.execution().advance(FIRST, fixture::requireAuthority));
        assertThat(fixture.records.get(FIRST).settled()).isEmpty();
        assertThat(fixture.events).containsExactly("issue:0", "stage:0");
    }

    private static UUID id(String value) {
        return UUID.nameUUIDFromBytes(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String hash(String value) {
        return Sha256Digests.sha256Hex(value);
    }

    private static CompactionPlan.Group group(long ordinal) {
        return new CompactionPlan.Group(ordinal, new CompactionPlan.Scope(hash("layout"), hash("partition"),
                OptionalInt.empty()), hash("input-" + ordinal), "input-" + ordinal, 2, 500L, 64L);
    }

    /** Deterministic test double for the independent durable journal and Worker drain services. */
    private static final class Fixture implements CompactionMaintenance, CompactionPageAuthority,
            CompactionPageExecution.StageExecutor {
        private final Map<CompactionPlanPage.Cursor, State> records = new HashMap<>();
        private final Map<CompactionPlanPage.Cursor, CompactionPlanPage> pages = new HashMap<>();
        private final Map<CompactionStage.Identity, CompactionStage.Receipt> staged = new HashMap<>();
        private final Set<CompactionStage.Identity> drained = new HashSet<>();
        private final List<String> events = new ArrayList<>();
        private int planReads;
        private int pointReads;
        private int windowReads;
        private boolean coalesce;
        private int actualStages;
        private boolean failAfterIssue;
        private boolean failAfterStage;
        private boolean failAfterSettlement;
        private boolean withholdDrains;
        private boolean loseLeaseAfterStage;
        private boolean leaseHeld = true;
        private Runnable afterSettlement = () -> {};

        private Fixture() {
            pages.put(FIRST, new CompactionPlanPage(FIRST, List.of(group(0), group(1)), Optional.of(SECOND)));
            pages.put(SECOND, new CompactionPlanPage(SECOND, List.of(group(2)), Optional.empty()));
        }

        private CompactionPageExecution execution() {
            return new CompactionPageExecution(this, this, this);
        }

        private void requireAuthority() {
            if (!leaseHeld) throw new IllegalStateException("maintenance lease is no longer held");
        }

        @Override
        public CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity admittedTable,
                CompactionPlan.Budget budget, Runnable requireAuthority) {
            requireAuthority.run();
            return PLAN;
        }

        @Override
        public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority) {
            requireAuthority.run();
            planReads++;
            return pages.get(cursor);
        }

        @Override
        public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
            requireActive.run();
            return staged.computeIfAbsent(attempt.identity(), key -> {
                actualStages++;
                return new CompactionStage.Receipt(key, hash("output-" + key.ordinal()),
                        "receipt-" + key.ordinal(), 1, 256L);
            });
        }

        @Override
        public Optional<State> load(CompactionPlanPage.Cursor cursor) {
            requireAuthority();
            pointReads++;
            return Optional.ofNullable(records.get(cursor));
        }

        @Override
        public List<State> loadWindow(CompactionPlanPage.Cursor first, int maxPages) {
            if (!coalesce) return CompactionPageAuthority.super.loadWindow(first, maxPages);
            requireAuthority();
            windowReads++;
            var states = new ArrayList<State>();
            var next = Optional.of(first);
            while (states.size() < maxPages && next.isPresent()) {
                var state = records.get(next.orElseThrow());
                if (state == null) break;
                states.add(state);
                if (state.settled().isEmpty()) break;
                next = state.issued().page().next();
            }
            return List.copyOf(states);
        }

        @Override
        public State issue(CompactionPlanPage page) {
            requireAuthority();
            if (page.cursor().ordinal() > 0 && records.get(FIRST).settled().isEmpty()) {
                throw new IllegalStateException("predecessor has not settled");
            }
            var newState = new State(new Issued(page, page.groups().stream()
                    .map(group -> new CompactionStage.Attempt(page.cursor().plan(), group, id("attempt-" + group.ordinal())))
                    .toList()), Optional.empty());
            records.put(page.cursor(), newState);
            events.add("issue:" + page.cursor().ordinal());
            if (failAfterIssue) {
                failAfterIssue = false;
                throw new IllegalStateException("issuance acknowledgement lost");
            }
            return newState;
        }

        @Override
        public List<CompactionStage.Receipt> stageOrReplay(Issued issued, Runnable requireAuthority) {
            requireAuthority.run();
            assertThat(records.get(issued.page().cursor()).issued()).isEqualTo(issued);
            events.add("stage:" + issued.page().cursor().ordinal());
            var receipts = issued.attempts().stream().map(attempt -> stage(attempt, requireAuthority)).toList();
            if (!withholdDrains) receipts.forEach(receipt -> drained.add(receipt.identity()));
            if (loseLeaseAfterStage) leaseHeld = false;
            if (failAfterStage) {
                failAfterStage = false;
                throw new IllegalStateException("stage acknowledgement lost");
            }
            return receipts;
        }

        @Override
        public State settleAfterDrains(Issued issued, List<CompactionStage.Receipt> receipts) {
            requireAuthority();
            if (!receipts.stream().allMatch(result -> drained.contains(result.identity()))) {
                throw new IllegalStateException("actual issued Worker still owns resources");
            }
            var settled = new State(issued, Optional.of(receipts));
            records.put(issued.page().cursor(), settled);
            events.add("settle:" + issued.page().cursor().ordinal());
            afterSettlement.run();
            if (failAfterSettlement) {
                failAfterSettlement = false;
                throw new IllegalStateException("settlement acknowledgement lost");
            }
            return settled;
        }
    }
}
