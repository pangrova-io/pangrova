package org.pangrova.connector.api.compaction;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class CompactionPlanPageTest {
    private static final UUID TABLE = UUID.fromString("11111111-1111-1111-1111-111111111111");
    private static final UUID RUN = UUID.fromString("22222222-2222-2222-2222-222222222222");
    private static final UUID ATTEMPT_A = UUID.fromString("33333333-3333-3333-3333-333333333333");
    private static final UUID ATTEMPT_B = UUID.fromString("44444444-4444-4444-4444-444444444444");
    private static final CompactionPlan.Budget BUDGET = new CompactionPlan.Budget(2, 128, 8,
            1_024L, 256L, 4, 2_048L);

    @Test
    void plansByExactOrderedPagesWithoutRowsOrGlobalGroupMaterialization() {
        var plan = plan("iceberg", "s-1", BUDGET);
        var first = CompactionPlanPage.Cursor.start(plan);
        var next = new CompactionPlanPage.Cursor(plan, 2, Optional.of("position-2"));
        var group0 = group(0, OptionalInt.empty(), "inventory-0", "a");
        var group1 = group(1, OptionalInt.empty(), "inventory-1", "b");
        var input = new ArrayList<>(List.of(group0, group1));
        var page = new CompactionPlanPage(first, input, Optional.of(next));
        input.clear();

        assertThat(page.groups()).containsExactly(group0, group1);
        assertThat(group0.scope()).isEqualTo(group1.scope());
        assertThat(new CompactionPlanPage(next, List.of(group(2, OptionalInt.empty(), "inventory-2", "c")),
                Optional.empty()).groups()).hasSize(1);
        // No data is a real terminal page, not a continuation loop.
        assertThat(new CompactionPlanPage(first, List.of(), Optional.empty()).groups()).isEmpty();
    }

    @Test
    void anIssuedContinuationMustNotTurnIntoAnEmptyTerminalPage() {
        for (String format : List.of("iceberg", "paimon", "lance")) {
            var plan = plan(format, "snapshot-1", BUDGET);
            var start = CompactionPlanPage.Cursor.start(plan);
            var next = new CompactionPlanPage.Cursor(plan, 1, Optional.of("position-1"));
            var first = new CompactionPlanPage(start,
                    List.of(group(0, OptionalInt.empty(), "inventory-0", "input")), Optional.of(next));
            var continuation = first.next().orElseThrow();
            assertThatIllegalArgumentException().isThrownBy(() ->
                    new CompactionPlanPage(continuation, List.of(), Optional.empty()))
                    .withMessageContaining("continuation");
            assertThat(new CompactionPlanPage(start, List.of(), Optional.empty()).groups()).isEmpty();
            var last = new CompactionPlanPage(continuation,
                    List.of(group(1, OptionalInt.empty(), "inventory-1", "input-1")), Optional.empty());
            assertThat(last.groups()).hasSize(1);
        }
    }

    @Test
    void admitsBucketScopeWithoutImposingIcebergGroupingSemantics() {
        var plan = plan("paimon", "p-3", BUDGET);
        var group0 = group(0, OptionalInt.of(2), "inventory-0", "a");
        var group1 = group(1, OptionalInt.of(3), "inventory-1", "b");
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan), List.of(group0, group1),
                Optional.empty());
        assertThat(page.groups()).extracting(CompactionPlan.Group::scope)
                .containsExactly(group0.scope(), group1.scope());
        assertThat(group0.scope()).isNotEqualTo(group1.scope());
    }

    @Test
    void rejectsNonAdvancingCursorAndOutOfBudgetOrUnorderedPages() {
        var plan = plan("iceberg", "s-1", BUDGET);
        var first = CompactionPlanPage.Cursor.start(plan);
        var group0 = group(0, OptionalInt.empty(), "inventory-0", "a");
        var group1 = group(1, OptionalInt.empty(), "inventory-1", "b");
        var group2 = group(2, OptionalInt.empty(), "inventory-2", "c");
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CompactionPlanPage(first, List.of(group0, group1, group2), Optional.empty()));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CompactionPlanPage(first, List.of(group1), Optional.empty()));
        assertThatIllegalArgumentException().isThrownBy(() -> new CompactionPlanPage(first,
                List.of(group0, group(1, OptionalInt.empty(), "inventory-0", "alias")), Optional.empty()));
        var different = plan("iceberg", "s-2", BUDGET);
        assertThatIllegalArgumentException().isThrownBy(() -> new CompactionPlanPage(first, List.of(group0),
                Optional.of(new CompactionPlanPage.Cursor(different, 1, Optional.of("other-plan")))));
        var repeating = new CompactionPlanPage.Cursor(plan, 2, Optional.of("same"));
        assertThatIllegalArgumentException().isThrownBy(() -> new CompactionPlanPage(repeating, List.of(group2),
                Optional.of(new CompactionPlanPage.Cursor(plan, 3, Optional.of("same")))));
        assertThatIllegalArgumentException().isThrownBy(() -> new CompactionPlanPage(first, List.of(),
                Optional.of(new CompactionPlanPage.Cursor(plan, 1, Optional.of("empty")))));
        var oversized = new CompactionPlan.Group(0, group0.scope(), group0.inputInventorySha256(), "a", 2,
                1_025, 10);
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CompactionPlanPage(first, List.of(oversized), Optional.empty()));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CompactionPlanPage(first, List.of(group(0, OptionalInt.empty(), "inventory-0",
                        "界".repeat(43))), Optional.empty()));
    }

    @Test
    void requiresEveryExactAttemptReceiptAndReturnsGroupOrder() {
        var plan = plan("iceberg", "s-1", BUDGET);
        var group0 = group(0, OptionalInt.empty(), "inventory-0", "a");
        var group1 = group(1, OptionalInt.empty(), "inventory-1", "b");
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan), List.of(group0, group1),
                Optional.empty());
        var left = new CompactionStage.Attempt(plan, group0, ATTEMPT_A);
        var right = new CompactionStage.Attempt(plan, group1, ATTEMPT_B);
        var receipt0 = receipt(left, "left");
        var receipt1 = receipt(right, "right");
        assertThat(page.verifyStaged(List.of(right, left), List.of(receipt1, receipt0)))
                .containsExactly(receipt0, receipt1);
        // A legitimate all-deleted group may stage a zero-output receipt, with explicit evidence.
        var emptyReceipt = new CompactionStage.Receipt(left.identity(), hash("empty"), "empty", 0, 0L);
        assertThat(page.verifyStaged(List.of(left, right), List.of(emptyReceipt, receipt1)))
                .containsExactly(emptyReceipt, receipt1);

        assertThatIllegalArgumentException().isThrownBy(() -> page.verifyStaged(List.of(left, right),
                List.of(receipt0)));
        assertThatIllegalArgumentException().isThrownBy(() -> page.verifyStaged(List.of(left, right),
                List.of(receipt0, receipt0)));
        var retired = new CompactionStage.Attempt(plan, group1, ATTEMPT_A);
        assertThatIllegalArgumentException().isThrownBy(() -> page.verifyStaged(List.of(left, right),
                List.of(receipt0, receipt(retired, "retired"))));
        assertThatIllegalArgumentException().isThrownBy(() -> page.verifyStaged(List.of(left, retired),
                List.of(receipt0, receipt(retired, "retired"))));
        var oversized = new CompactionStage.Receipt(right.identity(), hash("out"), "right", 5, 100L);
        assertThatIllegalArgumentException().isThrownBy(() -> page.verifyStaged(List.of(left, right),
                List.of(receipt0, oversized)));
        assertThatIllegalArgumentException().isThrownBy(() -> page.verifyStaged(List.of(left, right),
                List.of(receipt(left, "l".repeat(65)), receipt(right, "r".repeat(65)))));
    }

    @Test
    void bindsSourceLeaseAndBudgetInTheCanonicalPlanIdentity() {
        var plan = plan("iceberg", "s-1", BUDGET);
        assertThat(plan.identity()).isEqualTo(plan("iceberg", "s-1", BUDGET).identity());
        assertThat(plan.identity()).isNotEqualTo(plan("iceberg", "s-2", BUDGET).identity());
        var alteredBudget = new CompactionPlan.Budget(2, 128, 8, 1_024L, 255L, 4, 2_048L);
        assertThat(plan.identity()).isNotEqualTo(plan("iceberg", "s-1", alteredBudget).identity());
        var successor = new ConnectorMaintenanceRun(TABLE, RUN, "worker-owner", 2, "s-1");
        assertThat(plan.identity()).isNotEqualTo(new CompactionPlan(successor, plan.table(), plan.source(),
                plan.fingerprint(), BUDGET).identity());
        assertThatIllegalArgumentException().isThrownBy(() -> new CompactionPlan(successor, plan.table(),
                TableVersionToken.of("iceberg", "s-2"), plan.fingerprint(), BUDGET));
    }

    @Test
    void codecPreservesTheExactStoredShapeAndImmutablePage() {
        var plan = plan("lance", "snapshot-1", BUDGET);
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan),
                List.of(group(0, OptionalInt.empty(), "inventory-0", "input")),
                Optional.of(new CompactionPlanPage.Cursor(plan, 1, Optional.of("next"))));
        String planJson = "{\"run\":{\"tableId\":\"" + TABLE + "\",\"runId\":\"" + RUN
                + "\",\"holder\":\"worker-owner\",\"epoch\":1,\"versionBefore\":\"snapshot-1\"},"
                + "\"table\":{\"format\":\"lance\",\"formatTableUuid\":\"physical-table\","
                + "\"location\":\"file:///warehouse/table\",\"schemaFingerprint\":\"schema\"},"
                + "\"source\":{\"format\":\"lance\",\"token\":\"snapshot-1\"},\"fingerprint\":\"" + hash("plan")
                + "\",\"budget\":{\"maxGroupsPerPage\":2,\"maxReferenceBytesPerPage\":128,"
                + "\"maxInputFilesPerGroup\":8,\"maxInputBytesPerGroup\":1024,\"maxWorkingSetBytesPerGroup\":256,"
                + "\"maxOutputFilesPerGroup\":4,\"maxOutputBytesPerGroup\":2048}}";
        String json = "{\"cursor\":{\"plan\":" + planJson + ",\"ordinal\":0,\"token\":null},"
                + "\"groups\":[{\"ordinal\":0,\"scope\":{\"layoutFingerprint\":\"" + hash("layout")
                + "\",\"partitionFingerprint\":\"" + hash("partition") + "\",\"bucket\":null},"
                + "\"inputInventorySha256\":\"" + hash("inventory-0") + "\",\"inputReference\":\"input\","
                + "\"inputFiles\":2,\"inputBytes\":1000,\"workingSetBytes\":128}],"
                + "\"next\":{\"plan\":" + planJson + ",\"ordinal\":1,\"token\":\"next\"}}";
        assertThat(CompactionPlanPageCodec.toJson(page)).isEqualTo(json);
        assertThat(CompactionPlanPageCodec.fromJson(json)).isEqualTo(page);
        for (String format : List.of("iceberg", "paimon", "lance")) {
            var empty = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan(format, "s-1", BUDGET)),
                    List.of(), Optional.empty());
            assertThat(CompactionPlanPageCodec.fromJson(CompactionPlanPageCodec.toJson(empty))).isEqualTo(empty);
        }
    }

    @Test
    void codecRejectsFractionalAndOverflowedAdmissionNumbers() {
        var plan = plan("paimon", "snapshot-1", BUDGET);
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan),
                List.of(group(0, OptionalInt.of(3), "inventory-0", "input")), Optional.empty());
        String json = CompactionPlanPageCodec.toJson(page);
        for (String invalid : List.of(
                json.replace("\"ordinal\":0", "\"ordinal\":0.5"),
                json.replace("\"inputFiles\":2", "\"inputFiles\":2.75"),
                json.replace("\"inputBytes\":1000", "\"inputBytes\":1000.5"),
                json.replace("\"maxGroupsPerPage\":2", "\"maxGroupsPerPage\":4294967298"),
                json.replace("\"epoch\":1", "\"epoch\":18446744073709551617"),
                json.replace("\"ordinal\":0", "\"ordinal\":\"0\""))) {
            assertThatIllegalArgumentException().isThrownBy(() -> CompactionPlanPageCodec.fromJson(invalid));
        }
    }

    private static CompactionPlan plan(String format, String source, CompactionPlan.Budget budget) {
        return new CompactionPlan(new ConnectorMaintenanceRun(TABLE, RUN, "worker-owner", 1, source),
                new TableIdentity(format, "physical-table", "file:///warehouse/table", "schema"),
                TableVersionToken.of(format, source), hash("plan"), budget);
    }

    private static CompactionPlan.Group group(long ordinal, OptionalInt bucket, String inventory, String ref) {
        return new CompactionPlan.Group(ordinal, new CompactionPlan.Scope(hash("layout"), hash("partition"), bucket),
                hash(inventory), ref, 2, 1_000L, 128L);
    }

    private static CompactionStage.Receipt receipt(CompactionStage.Attempt attempt, String reference) {
        return new CompactionStage.Receipt(attempt.identity(), hash("output"), reference, 1, 512L);
    }

    private static String hash(String input) {
        return org.pangrova.common.crypto.Sha256Digests.sha256Hex(input);
    }
}
