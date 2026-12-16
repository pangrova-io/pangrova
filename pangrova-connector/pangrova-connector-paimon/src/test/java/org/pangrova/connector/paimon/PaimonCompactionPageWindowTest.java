package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.enums.PaimonRetainedCompactionCohort;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;

import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonCompactionPageWindowTest {
    private static final String FINGERPRINT = "e".repeat(64);
    private static final UUID TABLE = new UUID(0, 1);
    private static final UUID RUN = new UUID(0, 2);

    @Test
    void lookupMorReferenceKeepsItsOriginalBucketAndSeparatesNoChangelogMow() {
        var reference = new org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference(
                7, java.util.UUID.randomUUID(), 0, 3, 4, 901, "a".repeat(64), "b".repeat(64));
        var scope = new CompactionPlan.Scope("c".repeat(64), "d".repeat(64), java.util.OptionalInt.of(0));
        var group = new CompactionPlan.Group(0, scope, reference.digest(), reference.wire(), 3, 901, 901);
        assertThat(org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference.fromOriginalGroup(group))
                .contains(reference);
        assertThat(PaimonMowCompactionReference.fromOriginalGroup(group)).isEmpty();
        assertThat(PaimonWorkerCompactionResources.matchesRole(PaimonRetainedCompactionCohort.LOOKUP_MOR, group))
                .isTrue();
        for (var role : PaimonRetainedCompactionCohort.values()) {
            if (role != PaimonRetainedCompactionCohort.LOOKUP_MOR) {
                assertThat(PaimonWorkerCompactionResources.matchesRole(role, group)).isFalse();
            }
        }
        var wrongBytes = new CompactionPlan.Group(0, scope, reference.digest(), reference.wire(), 3, 902, 902);
        assertThatThrownBy(() ->
                org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference.fromOriginalGroup(wrongBytes))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original group");
        var changedVersion = new org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference(
                7, reference.publicationRevision(), 0, 3, 4, 901, "a".repeat(64), "e".repeat(64));
        var wrongVersion = new CompactionPlan.Group(0, scope, reference.digest(), changedVersion.wire(), 3, 901, 901);
        assertThatThrownBy(() ->
                org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference.fromOriginalGroup(wrongVersion))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original group");
    }

    @Test
    void firstPageReservesItsOutgoingCursorBeforeAcceptingAnotherGroup() {
        var groups = groups(3);
        var plan = plan(length(groups.get(0)) + length(groups.get(1)));
        var first = page(PaimonCompactionPageWindow.cursor(plan, 0), groups);
        assertThat(first.groups()).containsExactly(groups.get(0));
        assertThat(first.next()).contains(PaimonCompactionPageWindow.cursor(plan, 1));
    }

    @Test
    void resumedPageReservesItsIncomingCursorInAdditionToItsOutgoingCursor() {
        var groups = groups(4);
        int roomWithoutIncoming = length(groups.get(1)) + length(groups.get(2)) + cursorLength(3);
        var plan = plan(roomWithoutIncoming);
        var second = page(PaimonCompactionPageWindow.cursor(plan, 1), groups);
        assertThat(second.groups()).containsExactly(groups.get(1));
        assertThat(second.next()).contains(PaimonCompactionPageWindow.cursor(plan, 2));
    }

    @Test
    void exactBudgetStillAdmitsTwoPagesAndRetainsEveryGroupInOrder() {
        var groups = groups(3);
        int exact = length(groups.get(0)) + length(groups.get(1)) + cursorLength(2);
        var plan = plan(exact);
        var page1 = page(PaimonCompactionPageWindow.cursor(plan, 0), groups);
        assertThat(page1.groups()).containsExactly(groups.get(0), groups.get(1));
        assertThat(page1.next()).hasValueSatisfying(next ->
                assertThat(next.token().orElseThrow().length() + length(groups.get(0)) + length(groups.get(1)))
                        .isEqualTo(exact));
        var page2 = page(page1.next().orElseThrow(), groups);
        assertThat(page2.groups()).containsExactly(groups.get(2));
        assertThat(page2.next()).isEmpty();
    }

    @Test
    void aGroupWhoseContinuationDoesNotFitIsRejectedBeforeAnEmptyPageCanEscape() {
        var groups = groups(2);
        int limit = length(groups.get(0)) + cursorLength(1) - 1;
        assertThatThrownBy(() -> page(PaimonCompactionPageWindow.cursor(plan(limit), 0), groups))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("group and its cursors exceed the page budget");
        var single = page(PaimonCompactionPageWindow.cursor(plan(length(groups.get(0))), 0), groups(1));
        assertThat(single.groups()).containsExactly(groups.get(0));
        assertThat(single.next()).isEmpty();
    }

    @Test
    void replayPreservesOriginalCursorBytesAndExactIssuedAttempts() {
        var groups = groups(3);
        var plan = plan(length(groups.get(0)) + length(groups.get(1)) + cursorLength(2));
        var original = page(PaimonCompactionPageWindow.cursor(plan, 0), groups);
        var replay = page(PaimonCompactionPageWindow.cursor(plan, 0), groups(3));
        assertThat(replay).isEqualTo(original);
        assertThat(replay.next().orElseThrow().token()).contains(
                "2|7555c02d0b6e19a0ad43e6271b467fba9a044d249551de158e9c23f77c34f4cc");
        var attempt0 = new CompactionStage.Attempt(plan, groups.get(0), new UUID(0, 10));
        var attempt1 = new CompactionStage.Attempt(plan, groups.get(1), new UUID(0, 11));
        assertThat(replay.verifyIssued(List.of(attempt1, attempt0))).containsExactly(attempt0, attempt1);
        assertThat(page(replay.next().orElseThrow(), groups(3)))
                .isEqualTo(page(original.next().orElseThrow(), groups));
    }

    @Test
    void existingBase64ReferencesKeepTheirGroupLimitAndUnchangedCursor() {
        var groups = IntStream.range(0, 2).mapToObj(bucket -> {
            byte[] wire = new byte[256];
            Arrays.fill(wire, (byte) (bucket + 1));
            var scope = new CompactionPlan.Scope("c".repeat(64), "d".repeat(64), OptionalInt.of(bucket));
            return new CompactionPlan.Group(bucket, scope, Sha256Digests.sha256Hex(wire),
                    Base64.getEncoder().encodeToString(wire), 2, 901, 1024);
        }).toList();
        var plan = plan(new CompactionPlan.Budget(1, 4096, 2, 4096, 4096, 2, 4096));
        var first = page(PaimonCompactionPageWindow.cursor(plan, 0), groups);
        assertThat(first.groups()).containsExactly(groups.get(0));
        assertThat(first.next()).contains(PaimonCompactionPageWindow.cursor(plan, 1));
        var last = page(first.next().orElseThrow(), groups);
        assertThat(last.groups()).containsExactly(groups.get(1));
        assertThat(last.next()).isEmpty();
    }

    @Test
    void aReopenedCursorCannotSilentlyBecomeNoWorkForAShorterInventory() {
        var originalGroups = groups(3);
        var plan = plan(new CompactionPlan.Budget(1, 4096, 2, 4096, 4096, 2, 4096));
        var first = page(PaimonCompactionPageWindow.cursor(plan, 0), originalGroups);
        var selected = first.next().orElseThrow();
        assertThatThrownBy(() -> page(selected, groups(1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("outside the original group inventory");
        assertThatThrownBy(() -> page(selected, List.of())).isInstanceOf(IllegalStateException.class);
        var empty = page(PaimonCompactionPageWindow.cursor(plan, 0), List.of());
        assertThat(empty.groups()).isEmpty();
        assertThat(empty.next()).isEmpty();
    }

    private static CompactionPlanPage page(CompactionPlanPage.Cursor cursor, List<CompactionPlan.Group> groups) {
        return PaimonCompactionPageWindow.page(cursor, groups.size(), groups::get, () -> {});
    }

    private static List<CompactionPlan.Group> groups(int count) {
        return IntStream.range(0, count).mapToObj(bucket -> {
            var reference = new PaimonMowCompactionReference(7, bucket, 2, 3, 901, "a".repeat(64), "b".repeat(64));
            var scope = new CompactionPlan.Scope("c".repeat(64), "d".repeat(64), OptionalInt.of(bucket));
            return new CompactionPlan.Group(bucket, scope, reference.digest(), reference.wire(),
                    reference.dataFiles(), reference.bytes(), 1024);
        }).toList();
    }

    private static CompactionPlan plan(int referenceBytes) {
        return plan(new CompactionPlan.Budget(4, referenceBytes, 2, 4096, 4096, 2, 4096));
    }

    private static CompactionPlan plan(CompactionPlan.Budget budget) {
        var source = new TableVersionToken("PAIMON", "7");
        var run = new ConnectorMaintenanceRun(TABLE, RUN, "worker-owner", 1, source.token());
        var identity = new TableIdentity("PAIMON", TABLE.toString(), "s3://bucket/warehouse/table", "schema");
        return new CompactionPlan(run, identity, source, FINGERPRINT, budget);
    }

    private static int cursorLength(int ordinal) {
        return Integer.toString(ordinal).length() + 1 + 64;
    }

    private static int length(CompactionPlan.Group group) { return group.inputReference().length(); }
}
