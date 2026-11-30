package org.pangrova.coordinator.task;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerPlacementLoadTest {
    @Test
    void totalGrantAcceptsSignedMaximumAcrossBothStates() {
        var load = new WorkerPlacementLoad(1, 1, Long.MAX_VALUE - 1, 1);
        assertThat(load.enter(Long.MAX_VALUE - 1))
                .isEqualTo(new WorkerPlacementLoad(0, 2, 0, Long.MAX_VALUE));
        assertThat(load.release(true, 1))
                .isEqualTo(new WorkerPlacementLoad(1, 0, Long.MAX_VALUE - 1, 0));
    }

    @Test
    void rejectsCombinedGrantOverflowEvenWhenBothComponentsFit() {
        assertThatThrownBy(() -> new WorkerPlacementLoad(1, 1, Long.MAX_VALUE, 1))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> new WorkerPlacementLoad(0, 1, 0, Long.MAX_VALUE).prepare(1))
                .isInstanceOf(ArithmeticException.class);
    }

    @Test
    void rejectsInvalidNegativeGrantBeforeCheckingTotal() {
        assertThatThrownBy(() -> new WorkerPlacementLoad(1, 1, -1, Long.MAX_VALUE))
                .isInstanceOf(IllegalStateException.class);
    }
}
