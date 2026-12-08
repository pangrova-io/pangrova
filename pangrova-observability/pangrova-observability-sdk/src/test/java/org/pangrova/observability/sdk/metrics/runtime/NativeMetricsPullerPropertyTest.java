package org.pangrova.observability.sdk.metrics.runtime;

import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class NativeMetricsPullerPropertyTest {
    @Property(tries = 20)
    void consecutiveFailuresAlwaysUseSaturatedBackoff(@ForAll @IntRange(min = 1, max = 100) int count) {
        var puller = new NativeMetricsPuller(() -> null, 100L);
        for (int i = 0; i < count; i++) {
            puller.pull();
        }
        long expected = count >= 6 ? 6000L : 100L * (1L << count);
        assertThat(puller.getConsecutiveFailures()).isEqualTo(count);
        assertThat(puller.getNextPullDelayMs()).isEqualTo(expected);
    }

    @Property(tries = 10)
    void actualSuccessResetsBackoff(@ForAll @IntRange(min = 1, max = 10) int count) {
        var result = new AtomicReference<NativeMetricsSample>();
        var puller = new NativeMetricsPuller(result::get, 1000L);
        for (int i = 0; i < count; i++) {
            puller.pull();
        }
        var sample = NativeMetricsPullerTest.sample(1, 2, 3, 0);
        result.set(sample);
        puller.pull();
        assertThat(puller.lastSample()).contains(sample);
        assertThat(puller.getConsecutiveFailures()).isZero();
        assertThat(puller.getNextPullDelayMs()).isEqualTo(1000L);
    }
}
