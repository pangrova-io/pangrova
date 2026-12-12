package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonCompactionDraftBudgetTest {
    @Test
    void clampsHostCeilingsAndUsesOnlyTheActualOriginalTaskGrant() {
        var host = PaimonWorkerCompactionResources.DraftBudget.host(1L << 30, 4L << 30);
        assertThat(host.fileBytes()).isEqualTo(PaimonSharedObjectFileIO.MAX_METADATA_BYTES);
        assertThat(host.spoolBytes()).isEqualTo(PaimonWriteStage.MAX_SPOOL_BYTES);
        var actual = host.forTask(4L << 20, 3L << 20);
        assertThat(actual.fileBytes()).isEqualTo(3L << 20);
        assertThat(actual.spoolBytes()).isEqualTo(4L << 20);
        assertThatThrownBy(() -> host.forTask(4L << 20, (4L << 20) + 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void theOriginalReadGrantIncludesInputOutputReadbackAndKnownSchemaAllowance() {
        var source = new TableVersionToken("PAIMON", "1");
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, source.token());
        var plan = new CompactionPlan(run, new TableIdentity("PAIMON", "physical", "warehouse", "schema"),
                source, "b".repeat(64), new CompactionPlan.Budget(4, 65_536, 8, 4_096, 4_096, 4, 8_192));
        var group = new CompactionPlan.Group(0,
                new CompactionPlan.Scope("c".repeat(64), "d".repeat(64), OptionalInt.of(0)),
                "e".repeat(64), "inventory", 1, 1_024, 4_096);
        var attempt = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
        long read = group.inputBytes() + plan.budget().maxOutputBytesPerGroup() + 4_096;
        var grant = StageResourceGrant.newBuilder().setCpuSlots(1).setJvmHeapBytes(4_096)
                .setSpillBytes(16_384).setObjectStoreReadBytes(read).setObjectStoreWriteBytes(8_192).build();
        assertThat(PaimonWorkerCompactionResources.coversTask(attempt, grant, 16_384)).isTrue();
        assertThat(PaimonWorkerCompactionResources.schemaBudget(attempt, read).metadataBytes()).isEqualTo(4_096);
        assertThat(PaimonWorkerCompactionResources.schemaBudget(attempt, Long.MAX_VALUE).metadataBytes())
                .isEqualTo(PaimonManifestClosure.Budget.maximum().metadataBytes());
        var onlyData = grant.toBuilder().setObjectStoreReadBytes(group.inputBytes()).build();
        assertThat(PaimonWorkerCompactionResources.coversTask(attempt, onlyData, 16_384)).isFalse();
    }
}
