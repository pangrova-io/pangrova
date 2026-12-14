package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationSettlementExchangeTest {
    private static final String SHA = "a".repeat(64);
    private static final UUID RUN = new UUID(0, 7);

    @Test
    void terminalRoundTripsOnlyAtGroupZeroAndDoesNotRepresentAMissingGroup() throws IOException {
        var first = request(3, 0);
        var terminal = roundTrip(new LanceFinalizationSettlementExchange.Reply(first, 0, null));
        terminal.requireOriginal(first);
        assertThat(terminal.stage()).isNull();
        assertThatThrownBy(() -> new LanceFinalizationSettlementExchange.Reply(request(3, 1), 0, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceFinalizationSettlementExchange.Reply(first, 1, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static LanceFinalizationSettlementExchange.Reply roundTrip(
            LanceFinalizationSettlementExchange.Reply response) throws IOException {
        return CompactionStageFrames.encode(response, LanceFinalizationSettlementExchange.MAX_FRAME_BYTES)
                .read(LanceFinalizationSettlementExchange.Reply.class);
    }

    private static LanceFinalizationSettlementExchange.Call request(long page, int group) {
        var locator = new LanceCompactionFinalCommand(1, LanceFinalizationRole.PRODUCER, RUN,
                SHA, "1".repeat(32), SHA);
        return new LanceFinalizationSettlementExchange.Call(locator, page, group);
    }

}
