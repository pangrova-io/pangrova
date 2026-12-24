package org.pangrova.coordinator.metadata;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OriginalBlobExtentRoutingTest {
    @Test
    void legacyEagerMayConvertOnlyBeforeOriginalEnrollment() {
        assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(0, false, true, false)).isFalse();
        assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(0, false, true, true)).isTrue();
        assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(1, false, true, false)).isFalse();
        assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(1, false, true, true)).isFalse();
        assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(2, false, true, true)).isTrue();
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(2, false, true, false))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void specialLegacyRetainedInputNeverSwitchesEvenWithQualification() {
        for (int enrollment : new int[]{0, 1}) {
            assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(enrollment, false, false, false)).isFalse();
            assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(enrollment, false, false, true)).isFalse();
        }
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(2, false, false, true))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void explicitTypedBaseRequiresEagerAndQualifiedAndNeverDowngrades() {
        for (int enrollment : new int[]{0, 2}) {
            assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(enrollment, true, true, true)).isTrue();
            assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(enrollment, true, true, false))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(enrollment, true, false, true))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(enrollment, true, false, false))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(1, true, true, true))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(3, false, true, true))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
