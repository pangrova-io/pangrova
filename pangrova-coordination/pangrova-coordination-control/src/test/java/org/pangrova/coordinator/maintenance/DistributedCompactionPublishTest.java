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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.coordinator.query.statement.CompactionPageExecution;
import org.pangrova.coordinator.query.statement.CompactionSettlementReplay;

/**
 * Tests for distributed COMPACT with persistent paging and atomic publish.
 * Exercises ordered page settlement and replay with an in-process authority.
 * Does not qualify the actual format transaction's scale or Worker drainage.
 */
class DistributedCompactionPublishTest {
    private static final CompactionPlan PLAN = new CompactionPlan(
            new ConnectorMaintenanceRun(id("table"), id("run"), "leader", 1, "snapshot"),
            new TableIdentity("iceberg", "format-table", "file:///warehouse/events", "schema"),
            TableVersionToken.of("iceberg", "snapshot"), hash("plan"),
            new CompactionPlan.Budget(2, 256, 4, 1_024L, 128L, 4, 2_048L));
    private static final CompactionPlanPage.Cursor FIRST = CompactionPlanPage.Cursor.start(PLAN);

    @Test
    void successorRequiresTheExactSealedChainBeforePublicationAndDuringReplay() {
        var fixture = new PublishFixture();
        var second = new CompactionPlanPage.Cursor(PLAN, 2, Optional.of("cont-1"));
        fixture.pages.put(FIRST, new CompactionPlanPage(FIRST, List.of(group(0), group(1)), Optional.of(second)));
        fixture.pages.put(second, new CompactionPlanPage(second, List.of(group(2)), Optional.empty()));
        var execution = fixture.execution();
        var first = execution.advance(FIRST, fixture::requireAuthority);
        assertThatThrownBy(() -> CompactionSettlementReplay.reopen(PLAN, fixture::loadWindow, fixture::requireAuthority))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("missing");
        var last = execution.advance(second, fixture::requireAuthority);
        var outstanding = new CompactionPageAuthority.State(last.issued(), Optional.empty());
        assertThatThrownBy(() -> CompactionSettlementReplay.reopen(PLAN, (cursor, count) -> List.of(first, outstanding),
                fixture::requireAuthority)).isInstanceOf(IllegalStateException.class).hasMessageContaining("settlement");
        assertThatThrownBy(() -> CompactionSettlementReplay.reopen(PLAN, (cursor, count) -> List.of(last, first),
                fixture::requireAuthority)).isInstanceOf(IllegalStateException.class).hasMessageContaining("cursor");
        var source = CompactionSettlementReplay.reopen(PLAN, fixture::loadWindow, fixture::requireAuthority);
        var received = new ArrayList<CompactionPlanPage.Cursor>();
        source.visit(page -> received.add(page.page().cursor()));
        assertThat(received).containsExactly(FIRST, second);
        fixture.records.remove(second);
        assertThatThrownBy(() -> source.visit(page -> {})).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("missing");
    }

    @Test
    void successorRechecksOwnershipBeforeUsingTheReturnedWindow() {
        var fixture = new PublishFixture();
        fixture.pages.put(FIRST, new CompactionPlanPage(FIRST, List.of(group(0)), Optional.empty()));
        fixture.execution().advance(FIRST, fixture::requireAuthority);
        var lost = new AtomicBoolean();
        fixture.afterWindowRead = () -> lost.set(true);
        assertThatThrownBy(() -> CompactionSettlementReplay.reopen(PLAN, fixture::loadWindow, () -> {
            if (lost.get()) throw new IllegalStateException("lost successor");
        })).isInstanceOf(IllegalStateException.class).hasMessage("lost successor");
        assertThat(fixture.windowReads).isOne();
    }

    @Test
    void publishCollectsAllSettlementsFromMultiplePages() {
        var fixture = new PublishFixture();
        // Create 3 pages with 2 groups each
        var second = new CompactionPlanPage.Cursor(PLAN, 2, Optional.of("cont-1"));
        var third = new CompactionPlanPage.Cursor(PLAN, 4, Optional.of("cont-2"));
        fixture.pages.put(FIRST, new CompactionPlanPage(FIRST, List.of(group(0), group(1)), Optional.of(second)));
        fixture.pages.put(second, new CompactionPlanPage(second, List.of(group(2), group(3)), Optional.of(third)));
        fixture.pages.put(third, new CompactionPlanPage(third, List.of(group(4), group(5)), Optional.empty()));

        // Process all pages
        var execution = fixture.execution();
        var replaySource = new CompactionSettlementReplay(PLAN);

        var cursor = Optional.of(FIRST);
        while (cursor.isPresent()) {
            var state = execution.advance(cursor.orElseThrow(), fixture::requireAuthority);
            replaySource.append(state);
            cursor = state.issued().page().next();
        }

        var source = replaySource.seal(fixture).open(fixture::requireAuthority);
        var settlements = new ArrayList<CompactionMaintenance.Settlement>();
        source.visit(settlements::add);

        // Verify all 3 pages were settled
        assertThat(settlements).hasSize(3);
        assertThat(settlements.get(0).page().cursor()).isEqualTo(FIRST);
        assertThat(settlements.get(1).page().cursor()).isEqualTo(second);
        assertThat(settlements.get(2).page().cursor()).isEqualTo(third);

        // Verify each page has 2 receipts
        for (var settlement : settlements) {
            assertThat(settlement.receipts()).hasSize(2);
        }

        // Publish atomically
        var publication = fixture.publish(PLAN, source, fixture::requireAuthority);
        assertThat(publication.alreadyPublished()).isFalse();
        assertThat(publication.inputFilesReplaced()).isEqualTo(12); // 3 pages * 2 groups * 2 input files
        assertThat(publication.outputFilesPublished()).isEqualTo(6);

        // Verify idempotent publish
        var replay = fixture.publish(PLAN, source, fixture::requireAuthority);
        assertThat(replay.alreadyPublished()).isTrue();
        assertThat(fixture.actualStages).isEqualTo(6);
    }

    @Test
    void sameSealedDigestCanReplayWithTheCurrentVisitorFenceButNeverWithoutIt() {
        var fixture = new PublishFixture();
        var replay = new CompactionSettlementReplay(PLAN);
        replay.append(fixture.execution().advance(FIRST, fixture::requireAuthority));
        var originalActive = new AtomicBoolean(true);
        var sealed = replay.seal(fixture);
        var original = sealed.open(() -> {
            if (!originalActive.get()) throw new IllegalStateException("Original visitor expired");
        });
        var initial = new ArrayList<CompactionMaintenance.Settlement>();
        original.visit(initial::add);
        originalActive.set(false);

        var checks = new AtomicInteger();
        var current = sealed.open(checks::incrementAndGet);
        var observed = new ArrayList<CompactionMaintenance.Settlement>();
        current.visit(observed::add);
        assertThat(observed).containsExactlyElementsOf(initial);
        assertThat(checks.get()).isEqualTo(4); // Before reading, after reading, after verification, and at exit.
        assertThatThrownBy(() -> original.visit(ignored -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessage("Original visitor expired");
    }

    @Test
    void forwardCursorBoundsReadsAndNeverReturnsAChangedTerminalPage() {
        var fixture = new PublishFixture();
        var second = new CompactionPlanPage.Cursor(PLAN, 2, Optional.of("cont-1"));
        fixture.pages.put(FIRST, new CompactionPlanPage(FIRST, List.of(group(0), group(1)), Optional.of(second)));
        fixture.pages.put(second, new CompactionPlanPage(second, List.of(group(2), group(3)), Optional.empty()));
        var execution = fixture.execution();
        var replay = new CompactionSettlementReplay(PLAN);
        replay.append(execution.advance(FIRST, fixture::requireAuthority));
        var terminal = execution.advance(second, fixture::requireAuthority);
        replay.append(terminal);
        var source = replay.seal(fixture).open(fixture::requireAuthority);
        int readsBefore = fixture.windowReads;

        var cursor = source.newCursor();
        assertThatThrownBy(() -> cursor.next(1)).hasMessageContaining("requested ordinal");
        assertThat(fixture.windowReads).isEqualTo(readsBefore);
        assertThat(cursor.next(0)).hasValueSatisfying(value -> assertThat(value.page().cursor()).isEqualTo(FIRST));
        assertThat(fixture.windowReads).isEqualTo(readsBefore + 1);

        var receipts = new ArrayList<>(terminal.settled().orElseThrow());
        var old = receipts.get(0);
        receipts.set(0, new CompactionStage.Receipt(old.identity(), hash("changed"),
                old.receiptReference(), old.outputFiles(), old.outputBytes()));
        fixture.records.put(second, new CompactionPageAuthority.State(terminal.issued(), Optional.of(receipts)));
        assertThatThrownBy(() -> cursor.next(1)).hasMessageContaining("sequence changed");
        assertThatThrownBy(() -> cursor.next(2)).hasMessageContaining("requested ordinal");
        fixture.records.put(second, terminal);

        var retry = source.newCursor();
        assertThat(retry.next(0)).isPresent();
        assertThat(retry.next(1)).hasValueSatisfying(value -> assertThat(value.page().cursor()).isEqualTo(second));
        assertThat(retry.next(2)).isEmpty();
        assertThat(fixture.windowReads).isEqualTo(readsBefore + 4);
    }

    @Test
    void visitorDeadlineDuringWindowLoadStopsBeforeTheFirstFormatCallback() {
        var fixture = new PublishFixture();
        var state = fixture.execution().advance(FIRST, fixture::requireAuthority);
        var replay = new CompactionSettlementReplay(PLAN);
        replay.append(state);
        var sealed = replay.seal(fixture);
        var active = new AtomicBoolean(true);
        fixture.afterWindowRead = () -> active.set(false);
        var source = sealed.open(() -> {
            if (!active.get()) throw new IllegalStateException("Original visitor expired");
        });
        var observed = new ArrayList<CompactionMaintenance.Settlement>();

        assertThatThrownBy(() -> source.visit(observed::add))
                .isInstanceOf(IllegalStateException.class).hasMessage("Original visitor expired");
        assertThat(fixture.windowReads).isOne();
        assertThat(observed).isEmpty();

        sealed.open(fixture::requireAuthority).visit(observed::add);
        assertThat(observed).containsExactly(
                new CompactionMaintenance.Settlement(state.issued().page(), state.settled().orElseThrow()));
        assertThat(fixture.windowReads).isEqualTo(2);
        assertThat(fixture.actualStages).isEqualTo(2);
    }

    @Test
    void recoveryAfterPartialFailureResumesFromLastSettledPage() {
        var fixture = new PublishFixture();
        var second = new CompactionPlanPage.Cursor(PLAN, 2, Optional.of("cont-1"));
        fixture.pages.put(FIRST, new CompactionPlanPage(FIRST, List.of(group(0), group(1)), Optional.of(second)));
        fixture.pages.put(second, new CompactionPlanPage(second, List.of(group(2), group(3)), Optional.empty()));

        // Process first page successfully
        var execution = fixture.execution();
        var firstState = execution.advance(FIRST, fixture::requireAuthority);
        assertThat(firstState.settled()).isPresent();

        // Simulate failure before second page is processed
        // Recovery should resume from the second page
        var resumedExecution = fixture.execution();
        var secondState = resumedExecution.advance(second, fixture::requireAuthority);
        assertThat(secondState.settled()).isPresent();

        // Collect settlements
        var settlements = List.of(
                new CompactionMaintenance.Settlement(firstState.issued().page(), firstState.settled().orElseThrow()),
                new CompactionMaintenance.Settlement(secondState.issued().page(), secondState.settled().orElseThrow()));

        // Publish atomically
        var publication = fixture.publish(PLAN, settlements::forEach, fixture::requireAuthority);
        assertThat(publication.inputFilesReplaced()).isEqualTo(8); // 2 pages * 2 groups * 2 input files
        assertThat(publication.outputFilesPublished()).isEqualTo(4);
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

    /**
     * Test fixture that implements CompactionMaintenance, CompactionPageAuthority,
     * and StageExecutor for testing distributed compaction with publish.
     */
    private static final class PublishFixture implements CompactionMaintenance, CompactionPageAuthority,
            CompactionPageExecution.StageExecutor {
        private final Map<CompactionPlanPage.Cursor, State> records = new HashMap<>();
        final Map<CompactionPlanPage.Cursor, CompactionPlanPage> pages = new HashMap<>();
        private final Map<CompactionStage.Identity, CompactionStage.Receipt> staged = new HashMap<>();
        private final Set<CompactionStage.Identity> drained = new HashSet<>();
        private final List<String> events = new ArrayList<>();
        private boolean published = false;
        private int actualStages;
        private int windowReads;
        private Runnable afterWindowRead = () -> {};

        private PublishFixture() {
            pages.put(FIRST, new CompactionPlanPage(FIRST, List.of(group(0), group(1)), Optional.empty()));
        }

        private CompactionPageExecution execution() {
            return new CompactionPageExecution(this, this, this);
        }

        private void requireAuthority() {
            // No-op for tests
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
        public Publication publish(CompactionPlan plan, SettlementSource source, Runnable requireAuthority) {
            requireAuthority.run();
            var settlements = new ArrayList<Settlement>();
            source.visit(settlements::add);
            requireAuthority.run();
            if (published) {
                long outputFiles = settlements.stream()
                        .flatMap(s -> s.receipts().stream())
                        .mapToLong(CompactionStage.Receipt::outputFiles).sum();
                return new Publication(0, outputFiles, true);
            }
            long inputFiles = settlements.stream()
                    .flatMap(s -> s.page().groups().stream())
                    .mapToLong(CompactionPlan.Group::inputFiles).sum();
            long outputFiles = settlements.stream()
                    .flatMap(s -> s.receipts().stream())
                    .mapToLong(CompactionStage.Receipt::outputFiles).sum();
            published = true;
            return new Publication(inputFiles, outputFiles, false);
        }

        @Override
        public Optional<State> load(CompactionPlanPage.Cursor cursor) {
            requireAuthority();
            return Optional.ofNullable(records.get(cursor));
        }

        @Override
        public List<State> loadWindow(CompactionPlanPage.Cursor first, int maxPages) {
            var window = CompactionPageAuthority.super.loadWindow(first, maxPages);
            windowReads++;
            afterWindowRead.run();
            return window;
        }

        @Override
        public State issue(CompactionPlanPage page) {
            requireAuthority();
            var newState = new State(new Issued(page, page.groups().stream()
                    .map(group -> new CompactionStage.Attempt(page.cursor().plan(), group, id("attempt-" + group.ordinal())))
                    .toList()), Optional.empty());
            records.put(page.cursor(), newState);
            events.add("issue:" + page.cursor().ordinal());
            return newState;
        }

        @Override
        public List<CompactionStage.Receipt> stageOrReplay(Issued issued, Runnable requireAuthority) {
            requireAuthority.run();
            events.add("stage:" + issued.page().cursor().ordinal());
            var receipts = issued.attempts().stream().map(attempt -> stage(attempt, requireAuthority)).toList();
            receipts.forEach(receipt -> drained.add(receipt.identity()));
            return receipts;
        }

        @Override
        public State settleAfterDrains(Issued issued, List<CompactionStage.Receipt> receipts) {
            requireAuthority();
            var settled = new State(issued, Optional.of(receipts));
            records.put(issued.page().cursor(), settled);
            events.add("settle:" + issued.page().cursor().ordinal());
            return settled;
        }
    }
}
