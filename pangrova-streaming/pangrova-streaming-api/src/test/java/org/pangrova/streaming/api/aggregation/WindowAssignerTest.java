package org.pangrova.streaming.api.aggregation;

import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.aggregation.enums.WindowType;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class WindowAssignerTest {
    @Test
    void tumblingWindowUsesTheOwningAggregationType() {
        var spec = WindowSpec.tumble(Duration.ofSeconds(10));
        var assigner = new WindowAssigner(spec);
        assertThat(assigner.spec().type()).isEqualTo(WindowType.TUMBLE);
        assertThat(assigner.assign(second(12)))
                .containsExactly(bounds(10, 20));
        assertThat(assigner.assign(second(20)))
                .containsExactly(bounds(20, 30));
    }

    @Test
    void hoppingWindowReturnsEachContainingInterval() {
        var assigner = new WindowAssigner(WindowSpec.hop(Duration.ofSeconds(10), Duration.ofSeconds(5)));
        assertThat(assigner.spec().type()).isEqualTo(WindowType.HOP);
        assertThat(assigner.assign(second(12)))
                .containsExactly(bounds(10, 20), bounds(5, 15))
                .allMatch(window -> window.contains(second(12)));
    }

    @Test
    void sessionAssignmentReturnsAnIntervalForTheEvent() {
        var assigner = new WindowAssigner(WindowSpec.session(Duration.ofSeconds(3)));
        assertThat(assigner.spec().type()).isEqualTo(WindowType.SESSION);
        assertThat(assigner.assign(second(12))).containsExactly(bounds(12, 15));
    }

    @Test
    void cumulatingWindowReturnsTheCurrentStep() {
        var assigner = new WindowAssigner(WindowSpec.cumulate(Duration.ofSeconds(10), Duration.ofSeconds(2)));
        assertThat(assigner.spec().type()).isEqualTo(WindowType.CUMULATE);
        assertThat(assigner.assign(second(13))).containsExactly(bounds(10, 14));
    }

    @Test
    void closedWindowsUsesTheDeclaredExclusiveEnd() {
        var assigner = new WindowAssigner(WindowSpec.tumble(Duration.ofSeconds(10)));
        assertThat(assigner.closedWindows(List.of(bounds(10, 20), bounds(20, 30)), second(20)))
                .containsExactly(bounds(10, 20));
    }

    private static Instant second(long epochSecond) {
        return Instant.ofEpochSecond(epochSecond);
    }

    private static WindowBounds bounds(long start, long end) {
        return new WindowBounds(second(start), second(end));
    }
}
