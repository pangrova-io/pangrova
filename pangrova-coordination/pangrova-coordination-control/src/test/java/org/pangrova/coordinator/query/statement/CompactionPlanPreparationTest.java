package org.pangrova.coordinator.query.statement;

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

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class CompactionPlanPreparationTest {
    private static final CompactionPlan PLAN = new CompactionPlan(
            new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, "snapshot"),
            new TableIdentity("paimon", "format-table", "file:///warehouse/events", "schema"),
            TableVersionToken.of("paimon", "snapshot"), Sha256Digests.sha256Hex("plan"),
            new CompactionPlan.Budget(1, 256, 4, 1_024L, 1_024L, 4, 2_048L));
    private static final CompactionPlanPage.Cursor FIRST = CompactionPlanPage.Cursor.start(PLAN);
    private static final CompactionPlanPage.Cursor SECOND = cursor(1);
    private static final CompactionPlanPage.Cursor THIRD = cursor(2);
    private static final List<CompactionPlanPage> PAGES = List.of(
            page(FIRST, Optional.of(SECOND)), page(SECOND, Optional.of(THIRD)),
            page(THIRD, Optional.empty()));

    @Test
    void boundedPreparationReusesOneOpenTraversalAndYieldsBeforeIssuance() {
        var fixture = new Fixture();
        try (var preparation = fixture.open()) {
            // Two complete metadata pages fit the elapsed visit boundary; the
            // next visit starts with a fresh elapsed and page-count budget.
            assertThat(preparation.prepareVisit(FIRST, 3, Duration.ofNanos(7), () -> {})).isTrue();
            assertThat(fixture.persisted.values()).containsExactlyElementsOf(PAGES.subList(0, 2));
            assertThat(fixture.windowSizes).containsExactly(2);
            assertThat(fixture.opens).isOne();
            assertThat(fixture.closes).isZero();
            assertThat(preparation.prepareVisit(FIRST, 1, Duration.ofNanos(1), () -> {})).isTrue();
            assertThat(fixture.persisted.values()).containsExactlyElementsOf(PAGES);
            assertThat(fixture.closes).isOne();
            assertThat(preparation.prepareVisit(FIRST, 1, Duration.ofNanos(1), () -> {})).isFalse();
            assertThat(fixture.opens).isOne();
        }
        var progress = CompactionPageExecution.preparing(FIRST);
        assertThat(progress.preparing()).isTrue();
        assertThat(progress.pending()).isFalse();
        assertThat(progress.completedPages()).isZero();
        assertThat(progress.next()).contains(FIRST);
        assertThat(fixture.issued).isEmpty();

        // A provider need not implement the synchronous callback as well as
        // its cursor. The sealed metadata is the source for physical issuance.
        var deferred = CompactionPageExecution.withDeferredStages(fixture, fixture,
                (issued, checkpoint) -> Optional.empty());
        assertThat(deferred.advanceAvailable(FIRST, () -> {})).isEmpty();
        assertThat(fixture.issued).containsOnlyKeys(FIRST);
        assertThat(fixture.issued.get(FIRST).issued().page()).isEqualTo(PAGES.get(0));
        assertThat(fixture.opens).isOne();
    }

    @Test
    void closedOriginalCursorCanBeReplayedFromFirstDurablePageWithoutIssuing() {
        var fixture = new Fixture();
        try (var first = fixture.open()) {
            assertThat(first.prepareVisit(FIRST, 1, Duration.ofMinutes(1), () -> {})).isTrue();
            assertThat(fixture.persisted.values()).containsExactly(PAGES.get(0));
        }
        assertThat(fixture.closes).isOne();
        try (var resumed = fixture.open()) {
            assertThat(resumed.prepareVisit(FIRST, 1, Duration.ofMinutes(1), () -> {})).isTrue();
            assertThat(fixture.persisted.values()).containsExactly(PAGES.get(0));
            assertThat(resumed.prepareVisit(FIRST, 2, Duration.ofMinutes(1), () -> {})).isTrue();
            assertThat(fixture.persisted.values()).containsExactlyElementsOf(PAGES);
            assertThat(resumed.prepareVisit(FIRST, 1, Duration.ofMinutes(1), () -> {})).isFalse();
        }
        assertThat(fixture.opens).isEqualTo(2);
        assertThat(fixture.closes).isEqualTo(2);
        assertThat(fixture.issued).isEmpty();
    }

    @Test
    void recoveredIssuanceDoesNotRepeatMetadataProbeWhileTheWorkerIsPending() {
        var fixture = new Fixture();
        PAGES.forEach(fixture::append);
        fixture.issue(PAGES.get(0));
        try (var recovered = fixture.open()) {
            assertThat(recovered.prepareVisit(FIRST, 1, Duration.ofSeconds(30), () -> {})).isFalse();
            assertThat(recovered.prepareVisit(FIRST, 1, Duration.ofSeconds(30), () -> {})).isFalse();
            assertThat(fixture.issuedReads).isOne();
            assertThat(fixture.opens).isZero();
            assertThat(fixture.persisted.values()).containsExactlyElementsOf(PAGES);
        }
    }

    @Test
    void aGapIsRejectedBeforeThePreparationWindowObservesAnyMember() {
        var fixture = new Fixture();
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                fixture.appendWindow(List.of(PAGES.get(0), PAGES.get(2))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original cursor");
        assertThat(fixture.persisted).isEmpty();
        assertThat(fixture.issued).isEmpty();
    }

    private static CompactionPlanPage.Cursor cursor(long ordinal) {
        return new CompactionPlanPage.Cursor(PLAN, ordinal, Optional.of("page-" + ordinal));
    }

    private static CompactionPlanPage page(CompactionPlanPage.Cursor cursor,
            Optional<CompactionPlanPage.Cursor> next) {
        var scope = new CompactionPlan.Scope(Sha256Digests.sha256Hex("layout"),
                Sha256Digests.sha256Hex("partition"), OptionalInt.empty());
        var group = new CompactionPlan.Group(cursor.ordinal(), scope,
                Sha256Digests.sha256Hex("input-" + cursor.ordinal()),
                "input-" + cursor.ordinal(), 1, 500, 1_024);
        return new CompactionPlanPage(cursor, List.of(group), next);
    }

    /** Small deterministic metadata fixture; the integration probe exercises the SDK and PostgreSQL. */
    private static final class Fixture implements CompactionMaintenance, CompactionPageAuthority,
            CompactionPageAuthority.PlanPreparation {
        private final AtomicLong clock = new AtomicLong();
        private final Map<CompactionPlanPage.Cursor, CompactionPlanPage> persisted = new LinkedHashMap<>();

        private final Map<CompactionPlanPage.Cursor, State> issued = new LinkedHashMap<>();
        private final java.util.List<Integer> windowSizes = new java.util.ArrayList<>();
        private int opens;
        private int issuedReads;
        private int closes;

        CompactionPlanPreparation open() {
            return new CompactionPlanPreparation(PLAN, this, this, clock::get);
        }

        @Override
        public Optional<PlanPreparation> planPreparation(CompactionPlan plan) {
            return Optional.of(this);
        }

        @Override
        public boolean sealed() { return persisted.containsKey(THIRD); }

        @Override
        public void append(CompactionPlanPage page) {
            var previous = persisted.putIfAbsent(page.cursor(), page);
            if (previous != null) {
                assertThat(previous).isEqualTo(page);
            }
        }

        @Override
        public void appendWindow(List<CompactionPlanPage> pages) {
            CompactionPageAuthority.PlanPreparation.super.appendWindow(pages);
            windowSizes.add(pages.size());
        }

        @Override
        public CompactionPlanPage page(CompactionPlanPage.Cursor cursor) {
            return persisted.get(cursor);
        }

        @Override
        public Optional<PlanPageCursor> openPlanCursor(CompactionPlan plan, Runnable checkpoint) {
            opens++;
            return Optional.of(new PlanPageCursor() {
                private int index;
                @Override
                public CompactionPlanPage next(Runnable current) {
                    current.run();
                    clock.addAndGet(4);
                    return PAGES.get(index++);
                }

                @Override
                public void close() { closes++; }
            });
        }

        @Override
        public Optional<State> load(CompactionPlanPage.Cursor cursor) {
            issuedReads++;
            return Optional.ofNullable(issued.get(cursor));
        }

        @Override
        public State issue(CompactionPlanPage page) {
            assertThat(sealed()).isTrue();
            assertThat(persisted.get(page.cursor())).isEqualTo(page);
            var attempts = page.groups().stream()
                    .map(group -> new CompactionStage.Attempt(PLAN, group, UUID.randomUUID())).toList();
            var state = new State(new Issued(page, attempts), Optional.empty());
            issued.put(page.cursor(), state);
            return state;
        }

        @Override
        public State settleAfterDrains(Issued original, List<CompactionStage.Receipt> receipts) {
            throw new AssertionError("Preparation never settles work");
        }

        @Override public CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity table,
                CompactionPlan.Budget budget, Runnable checkpoint) { return PLAN; }

        @Override
        public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable checkpoint) {
            throw new AssertionError("Cursor provider does not fall back to repeated point planning");
        }

        @Override
        public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active) {
            throw new AssertionError("Preparation never stages work");
        }
    }
}
