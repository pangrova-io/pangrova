package org.pangrova.table.api.maintenance;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class CompactionWorkStatisticsTest {
    private static final long MIB = 1024L * 1024;
    private static final CompactionPlan PLAN = new CompactionPlan(
            new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, "source"),
            new TableIdentity("iceberg", "physical-table", "file:///warehouse/events", "schema"),
            TableVersionToken.of("iceberg", "source"), hash("plan"),
            new CompactionPlan.Budget(128, 64 * 1024, 500, 512 * MIB, 64 * MIB, 8, 512 * MIB));
    private static final CompactionPlan.Scope SCOPE = new CompactionPlan.Scope(hash("spec"), hash("partition"),
            OptionalInt.empty());

    @Test
    void distinguishesOutstandingAndSettledEmptyPages() {
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(PLAN), List.of(), Optional.empty());
        var issued = new CompactionPageAuthority.Issued(page, List.of());
        assertThat(new CompactionPageAuthority.State(issued, Optional.empty()).workStatistics()).isEmpty();
        assertThat(new CompactionPageAuthority.State(issued, Optional.of(List.of())).workStatistics())
                .contains(new CompactionWorkStatistics(1, 0, 0, 0, 0, 0, 0));
    }

    @Test
    void accumulatesMillionsOfEstimatedFilesInBoundedMetadataPages() {
        int pageCount = 100;
        int groupsPerPage = 128;
        var cursor = CompactionPlanPage.Cursor.start(PLAN);
        var total = CompactionWorkStatistics.empty();
        for (int i = 0; i < pageCount; i++) {
            var groups = new ArrayList<CompactionPlan.Group>();
            var attempts = new ArrayList<CompactionStage.Attempt>();
            var receipts = new ArrayList<CompactionStage.Receipt>();
            for (int j = 0; j < groupsPerPage; j++) {
                long ordinal = cursor.ordinal() + j;
                var group = new CompactionPlan.Group(ordinal, SCOPE, hash("input-" + ordinal),
                        "manifest-" + ordinal, 500, 512 * MIB, (j % 2 == 0 ? 32 : 64) * MIB);
                var attempt = new CompactionStage.Attempt(PLAN, group, UUID.randomUUID());
                groups.add(group);
                attempts.add(attempt);
                receipts.add(new CompactionStage.Receipt(attempt.identity(), hash("output-" + ordinal),
                        "receipt-" + ordinal, 4, 480 * MIB));
            }
            var next = i + 1 == pageCount ? Optional.<CompactionPlanPage.Cursor>empty()
                    : Optional.of(new CompactionPlanPage.Cursor(PLAN, cursor.ordinal() + groupsPerPage,
                            Optional.of("cursor-" + (i + 1))));
            var page = new CompactionPlanPage(cursor, groups, next);
            Collections.reverse(receipts); // Physical workers complete in arbitrary order.
            var issued = new CompactionPageAuthority.Issued(page, attempts);
            var state = new CompactionPageAuthority.State(issued, Optional.of(receipts));
            total = total.plus(state.workStatistics().orElseThrow());
            if (next.isPresent()) cursor = next.orElseThrow();
        }
        long groups = (long) pageCount * groupsPerPage;
        assertThat(total).isEqualTo(new CompactionWorkStatistics(pageCount, groups,
                500 * groups, 512 * MIB * groups, 64 * MIB, 4 * groups, 480 * MIB * groups));
    }

    @Test
    void keepsEstimateAndActualOutputSeparateAfterAValidZeroOutputGroup() {
        var group = new CompactionPlan.Group(0, SCOPE, hash("input"), "manifest", 2, 8 * MIB, MIB);
        var attempt = new CompactionStage.Attempt(PLAN, group, UUID.randomUUID());
        var output = new CompactionStage.Receipt(attempt.identity(), hash("empty-output"), "empty", 0, 0);
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(PLAN), List.of(group), Optional.empty());
        var issued = new CompactionPageAuthority.Issued(page, List.of(attempt));
        assertThat(new CompactionPageAuthority.State(issued, Optional.of(List.of(output))).workStatistics())
                .contains(new CompactionWorkStatistics(1, 1, 2, 8 * MIB, MIB, 0, 0));
    }

    private static String hash(String value) {
        return Sha256Digests.sha256Hex(value);
    }
}
