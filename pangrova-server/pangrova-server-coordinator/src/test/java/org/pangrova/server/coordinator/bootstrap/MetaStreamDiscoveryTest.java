package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcSourceInventory.PartitionExtent;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaStreamDiscoveryTest {
    @Test
    void idleLatestFreezesExactlyOnceAndNeverAdvancesFromALaterObservation() {
        var reader = new Source();
        var row = MetaStreamDiscovery.observe(reader, "kafka", Optional.empty(), () -> {});
        assertThat(row.getPartitions(0).getNext()).isEqualTo(10);
        assertThat(reader.decisions).isEqualTo(1);
        reader.end = 20;
        assertThat(MetaStreamDiscovery.observe(reader, "kafka", Optional.of(row), () -> {})).isEqualTo(row);
        assertThat(reader.decisions).isEqualTo(1);
        reader.begin = 11;
        assertThatThrownBy(() -> MetaStreamDiscovery.observe(reader, "kafka", Optional.of(row), () -> {}))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("expired");
        reader.begin = 0;
        reader.incarnation = "new-topic";
        assertThatThrownBy(() -> MetaStreamDiscovery.observe(reader, "kafka", Optional.of(row), () -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("physical source changed");
        assertThat(reader.decisions).isEqualTo(1);
    }

    @Test
    void sourceReplacementAndLeadershipLossAbortBeforePublication() {
        var reader = new Source();
        reader.replace = true;
        assertThatThrownBy(() -> MetaStreamDiscovery.observe(reader, "kafka", Optional.empty(), () -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("source changed");
        assertThatThrownBy(() -> MetaStreamDiscovery.observe(reader, "kafka", Optional.empty(),
                () -> { throw new IllegalStateException("term retired"); }))
                .isInstanceOf(IllegalStateException.class).hasMessage("term retired");
        assertThat(reader.decisions).isEqualTo(1);
    }

    private static final class Source implements CdcSourceReader {
        private static final TopicPartitionOffset KEY = new TopicPartitionOffset("orders", 0);
        private String incarnation = "original-topic";
        private long begin;
        private long end = 10;
        private boolean replace;
        private int decisions;

        @Override public Optional<CdcSourceInventory> exactInventory() {
            return Optional.of(new CdcSourceInventory("kafka", incarnation,
                    List.of(new PartitionExtent(KEY.topic(), KEY.partition(), begin, end))));
        }

        @Override public Map<TopicPartitionOffset, CdcInitialPosition> initialPositions(
                Collection<TopicPartitionOffset> partitions) {
            assertThat(partitions).isEqualTo(Set.of(KEY));
            decisions++;
            if (replace) incarnation = "replacement-topic";
            return Map.of(KEY, new CdcInitialPosition(CdcInitialPositionOrigin.LATEST, begin, end, end));
        }

        @Override public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
            throw new AssertionError("discovery must never consume records");
        }

        @Override public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("discovery cannot commit");
        }

        @Override public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("discovery cannot seek");
        }

        @Override public void close() {}
    }
}
