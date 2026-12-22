package org.pangrova.persistence.materialization.postgresql;

import org.junit.jupiter.api.Test;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.port.CommandRecord;
import org.pangrova.materialization.api.port.UnchangedCommandReceipt;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManualRefreshObservationReceiptTest {
    @Test
    void persistedNoWorkRefreshKeepsExactSourceEvidenceAndRejectsChanges() {
        var observed = "a".repeat(64);
        var object = MaterializationId.parse("tenant/lake.db.orders_dt");
        var receipt = new UnchangedCommandReceipt(new CommandId("manual-id"), object,
                new IncarnationId(new UUID(1, 1)), new Principal("requester"),
                new AttemptCommandIntent.NoWorkRefresh(observed), 7, 2, new GenerationId(new UUID(1, 2)));
        var durable = JdbcMaterializationCommandReceipts.record(receipt, Instant.EPOCH);
        assertThat(JdbcMaterializationCommandReceipts.decode(durable)).isEqualTo(receipt);
        var altered = new CommandRecord(durable.tenant(), durable.commandId(),
                durable.resultReference().replace(observed, "b".repeat(64)), Instant.EPOCH);
        assertThatThrownBy(() -> JdbcMaterializationCommandReceipts.decode(altered)).isInstanceOf(RuntimeException.class);
    }
}
