package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Only an explicitly supplied observer is notified, and it never changes the boundary result. */
class IcebergCompactionObservationTest {
    private static final UUID TABLE = UUID.fromString("11111111-1111-1111-1111-111111111111");
    private static final UUID RUN = UUID.fromString("22222222-2222-2222-2222-222222222222");

    private record Boundary(String point, UUID table, UUID run, long epoch, long ordinal, String evidence) {}

    @Test
    void defaultObservationReportsNothing() {
        var defaulted = IcebergCompactionObservation.none();
        assertThat(defaulted.present()).isFalse();
        assertThat(IcebergCompactionObservation.of(null)).isSameAs(defaulted);
        defaulted.beforeSettlement(TABLE, RUN, 3, 1, "attempts");
        defaulted.beforePublication(TABLE, RUN, 3);
        assertThat(defaulted.present()).isFalse();
        assertThat(IcebergCompactionObservation.none()).isSameAs(defaulted);
    }

    @Test
    void explicitObserverReportsEveryOriginalBoundaryExactlyOnce() {
        var observed = new ArrayList<Boundary>();
        var observation = IcebergCompactionObservation.of(
                (point, table, run, epoch, ordinal, evidence) -> observed.add(
                        new Boundary(point, table, run, epoch, ordinal, evidence)));
        assertThat(observation.present()).isTrue();
        observation.beforeSettlement(TABLE, RUN, 7, 2, "[Attempt[a]]");
        observation.beforePublication(TABLE, RUN, 7);
        assertThat(observed).containsExactly(
                new Boundary("settlement", TABLE, RUN, 7, 2, "[Attempt[a]]"),
                new Boundary("publication", TABLE, RUN, 7, 0, ""));
    }

    @Test
    void missingEvidenceIsReportedAsEmpty() {
        var observed = new ArrayList<Boundary>();
        IcebergCompactionObservation.of(
                (point, table, run, epoch, ordinal, evidence) -> observed.add(
                        new Boundary(point, table, run, epoch, ordinal, evidence)))
                .beforeSettlement(TABLE, RUN, 1, 0, null);
        assertThat(observed).containsExactly(new Boundary("settlement", TABLE, RUN, 1, 0, ""));
    }

    @Test
    void observerFailureStopsTheOriginalBoundary() {
        var publication = IcebergCompactionObservation.of((point, table, run, epoch, ordinal, evidence) -> {
            throw new java.io.IOException("paused at " + point);
        });
        assertThatThrownBy(() -> publication.beforePublication(TABLE, RUN, 4))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("paused at publication");
        var runtime = IcebergCompactionObservation.of((point, table, run, epoch, ordinal, evidence) -> {
            throw new IllegalArgumentException("refused at " + point);
        });
        assertThatThrownBy(() -> runtime.beforeSettlement(TABLE, RUN, 4, 1, ""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("refused at settlement");
    }

    @Test
    void distinctObservationsNeverShareState() {
        var left = new ArrayList<Boundary>();
        var right = new ArrayList<Boundary>();
        IcebergCompactionObservation.of((point, table, run, epoch, ordinal, evidence) -> left.add(
                new Boundary(point, table, run, epoch, ordinal, evidence))).beforePublication(TABLE, RUN, 1);
        IcebergCompactionObservation.of((point, table, run, epoch, ordinal, evidence) -> right.add(
                new Boundary(point, table, run, epoch, ordinal, evidence))).beforeSettlement(TABLE, RUN, 1, 0, "");
        assertThat(left).containsExactly(new Boundary("publication", TABLE, RUN, 1, 0, ""));
        assertThat(right).containsExactly(new Boundary("settlement", TABLE, RUN, 1, 0, ""));
        assertThat(List.copyOf(left)).hasSize(1);
    }
}
