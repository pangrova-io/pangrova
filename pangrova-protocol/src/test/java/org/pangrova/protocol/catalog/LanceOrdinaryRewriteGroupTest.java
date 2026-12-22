package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceOrdinaryRewriteGroupTest {
    @Test
    void retainsOfficialOrdinaryFixtureGroupAndExactOriginalOptionsInExistingReference() {
        // Same bounded ordinary profile and exact original group facts as the official SDK15 fixture.
        long mib = 1024L * 1024;
        var profile = new LanceOrdinaryRewriteGroup.Profile(64, 8 * mib, 8 * mib,
                4, 2, mib, 0, 2, mib, mib, 64, 64, 8 * mib, Float.floatToRawIntBits(0.1F));
        String source = "641cc814774f66e591b91638c0b6373b85a0bd31eaf6115264d88032ac20c671";
        String planSha = "0c21f67873ba7258cc0e16a2f35c1eb05ae40bca1d53e6810ba8e90ab1220ccf";
        String task = "f852eb936f327a29e9dfce5775501963d527e502175cad6d3f9ba60b64e11710";
        String inventory = "2d543af52a86bd59aa615b61740f9a4c47a4b181d9610f1f523023ce994b11b3";
        var binding = new LanceOrdinaryRewriteGroup(source, planSha, 0, task, inventory, 3, 1707, 6, profile);
        UUID table = UUID.randomUUID();
        var version = LanceCompactionAuthority.version("ordinary-table", 4, 5);
        var run = new ConnectorMaintenanceRun(table, UUID.randomUUID(), "ordinary-owner", 1, version.token());
        var plan = new CompactionPlan(run, new TableIdentity("LANCE", "ordinary-table", "s3://bucket/table.lance",
                "a".repeat(64)), version, planSha, new CompactionPlan.Budget(2, 4096, 8, 8 * mib, 8 * mib, 8, 8 * mib));
        var group = new CompactionPlan.Group(0, new CompactionPlan.Scope("b".repeat(64), "c".repeat(64),
                OptionalInt.empty()), inventory, binding.inputReference(), 3, 1707, 8 * mib);
        var attempt = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
        var reopened = LanceOrdinaryRewriteGroup.fromAttempt(attempt);
        assertThat(reopened).isEqualTo(binding);
        assertThat(reopened.inputReference())
                .startsWith("lance-roster-sdk15-v2:" + source + ":" + planSha + ":0:" + task);
        assertThat(reopened.inputReference().length()).isLessThan(1024);
        assertThat(reopened.profile().nativeBytes()).isEqualTo(24 * mib + 2 * 64 * 1024);

        // Even byte-identical bounds and receipts cannot make an indexed plan an ordinary attempt.
        var indexed = new CompactionPlan.Group(group.ordinal(), group.scope(), group.inputInventorySha256(),
                binding.inputReference().replace("lance-roster-sdk15-v2:", "lance-indexed-btree-sdk15-v1:"),
                group.inputFiles(), group.inputBytes(), group.workingSetBytes());
        assertThatThrownBy(() -> LanceOrdinaryRewriteGroup.fromAttempt(
                new CompactionStage.Attempt(plan, indexed, attempt.attemptId())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("reference is not supported");
    }
}
