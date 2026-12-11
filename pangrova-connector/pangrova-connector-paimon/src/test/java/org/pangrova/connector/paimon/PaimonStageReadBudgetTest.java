package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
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

    @Test
    void exactOutputReadbackFitsOnceAndDoesNotDoubleChargeItsTransportWindows() throws Exception {
        var meter = new PaimonStageReadBudget(64);
        meter.accept(7);
        try (var readback = meter.reserveReadback(57)) {
            assertThat(meter.charged()).isEqualTo(7);
            assertThatThrownBy(() -> meter.reserveReadback(1)).isInstanceOf(IOException.class)
                    .hasMessageContaining("cannot verify the complete output");
            readback.accept(48);
            readback.accept(9);
            readback.requireComplete();
            assertThat(meter.charged()).isEqualTo(64);
        }
        assertThatThrownBy(() -> meter.accept(1)).hasMessageContaining("cumulative read grant exceeded");
    }

    @Test
    void concurrentSdkRangesCannotConsumeTheKnownOutputReadback() throws Exception {
        var meter = new PaimonStageReadBudget(64);
        var executor = Executors.newSingleThreadExecutor();
        try (var readback = meter.reserveReadback(32)) {
            executor.submit(() -> meter.accept(32)).get(5, TimeUnit.SECONDS);
            var competing = executor.submit(() -> meter.accept(1));
            assertThatThrownBy(() -> competing.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .hasMessageContaining("cumulative read grant exceeded");
            readback.accept(32);
            readback.requireComplete();
            assertThat(meter.charged()).isEqualTo(64);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void abandonedReadbackReleasesOnlyItsUnusedRanges() throws Exception {
        var meter = new PaimonStageReadBudget(64);
        try (var readback = meter.reserveReadback(48)) {
            meter.accept(16);
            readback.accept(24); // An entered range remains charged, even if its provider read fails.
        }
        assertThat(meter.charged()).isEqualTo(40);
        try (var remaining = meter.reserveReadback(24)) {
            assertThatThrownBy(() -> meter.reserveReadback(1)).isInstanceOf(IOException.class);
            remaining.accept(24);
            remaining.requireComplete();
        }
        assertThat(meter.charged()).isEqualTo(64);
        try (var zero = meter.reserveReadback(0)) {
            zero.requireComplete();
        }
    }
}
