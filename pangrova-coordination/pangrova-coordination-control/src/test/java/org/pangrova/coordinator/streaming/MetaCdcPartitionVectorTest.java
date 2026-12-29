package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.protocol.meta.v1.StreamCommitProgress;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamInitialOffset;
import org.pangrova.protocol.meta.v1.StreamPartitionProgress;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.cdc.CdcTaskRange;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaCdcPartitionVectorTest {

    private static final String TOPIC = "events";
    private static final TopicPartitionOffset FIRST = new TopicPartitionOffset(TOPIC, 0);
    private static final TopicPartitionOffset SECOND = new TopicPartitionOffset(TOPIC, 1);

    @Test
    void plansBoundedTwoPartitionRangesFromCommittedMetaPositions() throws Exception {
        var enrollment = StreamEnrollment.parseFrom(enrollment().toByteArray());
        var progress = StreamCommitProgress.parseFrom(progress(14, 25).toByteArray());
        var vector = MetaCdcPartitionVector.from(Optional.of(enrollment), Optional.of(progress));
        assertThat(vector.originalRows().get(FIRST).getNext()).isEqualTo(10);
        assertThat(vector.originalRows().get(SECOND).getNext()).isEqualTo(20);
        assertThat(vector.checkpoint().source()).contains(
                new org.pangrova.common.cdc.CdcSourceIncarnation("kafka", "events-source"));
        assertThat(vector.checkpoint().initialPositions().get(FIRST).nextOffset()).isEqualTo(10);
        assertThat(MetaCdcPartitionVector.forObservedSource("kafka", observed(60, 60).inventory(),
                Optional.of(enrollment), Optional.of(progress)).checkpoint()).isEqualTo(vector.checkpoint());
        assertThat(vector.checkpoint().nextOffsets()).isEqualTo(Map.of(FIRST, 14L, SECOND, 25L));

        var window = CdcTaskPlanner.planRanges(observed(60, 60), vector.checkpoint().nextOffsets(),
                8, 4, 3, 2, Optional.empty());
        assertThat(window.groups()).containsExactly(
                List.of(new CdcTaskRange(TOPIC, 0, 14, 18), new CdcTaskRange(TOPIC, 0, 18, 22)),
                List.of(new CdcTaskRange(TOPIC, 1, 25, 29)));
        assertThat(window.starts()).isEqualTo(Map.of(FIRST, 14L, SECOND, 25L));
        assertThat(window.ends()).isEqualTo(Map.of(FIRST, 22L, SECOND, 29L));
        assertThat(window.lastSelected()).contains(SECOND);
        assertThat(vector.checkpoint().nextOffsets()).isEqualTo(Map.of(FIRST, 14L, SECOND, 25L));
    }

    @Test
    void preservesInitialPositionsAndIdleVectorWithoutInventingProgress() {
        var vector = MetaCdcPartitionVector.from(Optional.of(enrollment()), Optional.empty());
        assertThat(vector.checkpoint().nextOffsets()).isEqualTo(Map.of(FIRST, 10L, SECOND, 20L));
        var window = CdcTaskPlanner.planRanges(observed(10, 20), vector.checkpoint().nextOffsets(),
                8, 4, 3, 2, Optional.empty());
        assertThat(window.groups()).isEmpty();
        assertThat(window.starts()).isEmpty();
        assertThat(window.ends()).isEmpty();
        assertThat(window.lastSelected()).isEmpty();
    }

    @Test
    void partialCommittedProgressKeepsTheUnchangedPartitionAtItsOriginalPosition() {
        var progress = StreamCommitProgress.newBuilder().addPoints(point(0, 14)).build();
        var vector = MetaCdcPartitionVector.from(Optional.of(enrollment()), Optional.of(progress));
        assertThat(vector.checkpoint().nextOffsets()).isEqualTo(Map.of(FIRST, 14L, SECOND, 20L));
        var window = CdcTaskPlanner.planRanges(observed(14, 23), vector.checkpoint().nextOffsets(),
                8, 4, 3, 2, Optional.empty());
        assertThat(window.groups()).containsExactly(List.of(new CdcTaskRange(TOPIC, 1, 20, 23)));
        assertThat(window.ends()).isEqualTo(Map.of(SECOND, 23L));
        assertThat(vector.originalRows().get(FIRST).getNext()).isEqualTo(10);
    }

    @Test
    void rejectsUnknownAndRegressingPartitionsBeforeOrdinaryRangePlanning() {
        assertThatThrownBy(() -> MetaCdcPartitionVector.from(Optional.of(enrollment()),
                Optional.of(StreamCommitProgress.newBuilder().addPoints(point(2, 30)).build())))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> MetaCdcPartitionVector.from(Optional.of(enrollment()),
                Optional.of(progress(9, 25))))
                .isInstanceOf(IllegalStateException.class);
        var vector = MetaCdcPartitionVector.from(Optional.of(enrollment()), Optional.of(progress(14, 25)));
        var source = new CdcTaskPlanner.SourceOffsets(new CdcSourceInventory("kafka", "events-source",
                List.of(new CdcSourceInventory.PartitionExtent(TOPIC, 0, 0, 60),
                        new CdcSourceInventory.PartitionExtent(TOPIC, 1, 0, 60),
                        new CdcSourceInventory.PartitionExtent(TOPIC, 2, 0, 60))));
        assertThatThrownBy(() -> CdcTaskPlanner.planRanges(source, vector.checkpoint().nextOffsets(),
                8, 4, 3, 2, Optional.empty()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void logicalCheckpointRequiresMatchingPartitionKeysAndAnExactSource() {
        var vector = MetaCdcPartitionVector.from(Optional.of(enrollment()), Optional.empty());
        var checkpoint = vector.checkpoint();
        assertThatThrownBy(() -> new org.pangrova.streaming.api.checkpoint.CdcSourceCheckpoint(
                checkpoint.source(), checkpoint.initialPositions(), Map.of(FIRST, 10L)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new org.pangrova.streaming.api.checkpoint.CdcSourceCheckpoint(
                Optional.empty(), checkpoint.initialPositions(), checkpoint.nextOffsets()))
                .isInstanceOf(IllegalStateException.class);
    }

    private static StreamEnrollment enrollment() {
        return StreamEnrollment.newBuilder().setProvider("kafka").setIncarnation("events-source")
                .addPartitions(initial(0, 10)).addPartitions(initial(1, 20)).build();
    }

    private static StreamInitialOffset initial(int partition, long next) {
        return StreamInitialOffset.newBuilder().setTopic(TOPIC).setPartition(partition)
                .setBegin(0).setEnd(60).setOrigin(3).setNext(next).build();
    }

    private static StreamCommitProgress progress(long first, long second) {
        return StreamCommitProgress.newBuilder().addPoints(point(0, first)).addPoints(point(1, second)).build();
    }

    private static StreamPartitionProgress point(int partition, long next) {
        return StreamPartitionProgress.newBuilder().setTopic(TOPIC).setPartition(partition).setNext(next).build();
    }

    private static CdcTaskPlanner.SourceOffsets observed(long firstEnd, long secondEnd) {
        return new CdcTaskPlanner.SourceOffsets(new CdcSourceInventory("kafka", "events-source",
                List.of(new CdcSourceInventory.PartitionExtent(TOPIC, 0, 0, firstEnd),
                        new CdcSourceInventory.PartitionExtent(TOPIC, 1, 0, secondEnd))));
    }
}
