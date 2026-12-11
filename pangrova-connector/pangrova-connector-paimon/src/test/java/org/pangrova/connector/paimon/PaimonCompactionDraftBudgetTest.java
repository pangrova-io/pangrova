package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;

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
}
