package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonStageReadBudgetTest {
    @Test
    void concurrentPhysicalRangesShareOneOriginalLimitWithoutRefund() throws Exception {
        var meter = new PaimonStageReadBudget(64);
        var executor = Executors.newFixedThreadPool(4);
        try {
            var ranges = new ArrayList<Callable<Long>>();
            for (int i = 0; i < 8; i++) {
                ranges.add(() -> {
                    meter.accept(8);
                    return meter.charged();
                });
            }
            for (var result : executor.invokeAll(ranges)) assertThat(result.get()).isBetween(8L, 64L);
            assertThat(meter.charged()).isEqualTo(64);
            assertThatThrownBy(() -> meter.accept(1)).hasMessageContaining("cumulative read grant exceeded");
            assertThat(meter.charged()).isEqualTo(64);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }
}
