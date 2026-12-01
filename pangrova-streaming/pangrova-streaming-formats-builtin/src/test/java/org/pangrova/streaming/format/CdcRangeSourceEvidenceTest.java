package org.pangrova.streaming.format;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.cdc.CdcRangeIngestor;
import org.pangrova.streaming.cdc.CdcRangeIngestSpec;
import org.pangrova.streaming.cdc.CdcTaskRange;
import org.pangrova.streaming.format.canal.CanalJsonConverter;
import org.pangrova.streaming.format.debezium.DebeziumJsonConverter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual format converters through the bounded range ingest, with a deterministic local source fixture. */
class CdcRangeSourceEvidenceTest {
    private static final CdcSourceIncarnation SOURCE = new CdcSourceIncarnation("fixture", "fixture-physical-source");

    @Test
    void exactRangeEvidenceDistinguishesOffsetsRowsSourceTimeAndDuplicates() {
        var first = new CdcTaskRange("orders", 0, 10, 14);
        var second = new CdcTaskRange("orders", 1, 20, 22);
        var multi = record(0, 10, """
                {"type":"INSERT","data":[{"id":1},{"id":2}],"es":1000,"ts":9999999}
                """);
        var reader = new Reader(List.of(multi, multi, record(1, 20, """
                {"type":"INSERT","data":[{"id":5}],"ts":9999999}
                """), record(0, 13, """
                {"type":"DELETE","data":[{"id":3}],"es":800}
                """), record(1, 21, """
                {"type":"INSERT","data":[{"id":6}],"es":300}
                """)));
        List<CdcEnvelope> staged = new ArrayList<>();
        var result = new CdcRangeIngestor(spec(first, second), reader, new CanalJsonConverter(), changes -> {
            staged.addAll(changes);
            return List.of(new byte[]{1});
        }, () -> false).ingest();
        assertThat(reader.seeks).containsExactlyInAnyOrderEntriesOf(Map.of(first.partitionKey(), 10L,
                second.partitionKey(), 20L));
        assertThat(result.consumedRecordCount()).isEqualTo(4);
        assertThat(result.decodedEnvelopeCount()).isEqualTo(5);
        assertThat(staged).hasSize(5);
        assertThat(result.eventTimeEvidence().ranges()).hasSize(2);
        assertThat(result.eventTimeEvidence().ranges().get(0)).satisfies(evidence -> {
            assertThat(evidence.range().topic()).isEqualTo(first.topic());
            assertThat(evidence.range().partition()).isEqualTo(first.partition());
            assertThat(evidence.range().startOffset()).isEqualTo(first.startOffset());
            assertThat(evidence.range().endOffset()).isEqualTo(first.endOffset());
            assertThat(evidence.consumedRecords()).isEqualTo(2);
            assertThat(evidence.decodedEnvelopes()).isEqualTo(3);
            assertThat(evidence.missingEventTimes()).isZero();
            assertThat(evidence.earliest()).contains(Instant.ofEpochMilli(800));
            assertThat(evidence.latest()).contains(Instant.ofEpochMilli(1000));
        });
        assertThat(result.eventTimeEvidence().ranges().get(1)).satisfies(evidence -> {
            assertThat(evidence.range().topic()).isEqualTo(second.topic());
            assertThat(evidence.range().partition()).isEqualTo(second.partition());
            assertThat(evidence.range().startOffset()).isEqualTo(second.startOffset());
            assertThat(evidence.range().endOffset()).isEqualTo(second.endOffset());
            assertThat(evidence.consumedRecords()).isEqualTo(2);
            assertThat(evidence.decodedEnvelopes()).isEqualTo(2);
            assertThat(evidence.missingEventTimes()).isEqualTo(1);
            assertThat(evidence.earliest()).contains(Instant.ofEpochMilli(300));
            assertThat(evidence.latest()).contains(Instant.ofEpochMilli(300));
        });
    }

    @Test
    void actualTombstoneControlCarriesNoRowsButFinishesATypedEmptyRange() {
        var range = new CdcTaskRange("orders", 0, 0, 1);
        var reader = new Reader(List.of(record(0, 0, null)));
        var result = new CdcRangeIngestor(spec(range), reader, new DebeziumJsonConverter(),
                changes -> {
                    assertThat(changes).isEmpty();
                    return List.of(new byte[]{1});
                }, () -> false).ingest(true);
        assertThat(result.consumedRecordCount()).isEqualTo(1);
        assertThat(result.decodedEnvelopeCount()).isZero();
        assertThat(result.commitFragments()).containsExactly(new byte[]{1});
        assertThat(result.eventTimeEvidence().ranges()).singleElement().satisfies(evidence -> {
            assertThat(evidence.controlRecords()).isEqualTo(1);
            assertThat(evidence.earliest()).isEmpty();
            assertThat(evidence.latest()).isEmpty();
        });
    }

    @Test
    void malformedSecondRowCannotStageFirstOrReturnAnAcceptedRange() {
        var range = new CdcTaskRange("orders", 0, 0, 1);
        var reader = new Reader(List.of(record(0, 0, """
                {"type":"INSERT","data":[{"id":1},null]}
                """)));
        var ingestor = new CdcRangeIngestor(spec(range), reader, new CanalJsonConverter(),
                changes -> { throw new AssertionError("Partial row staging"); }, () -> false);
        assertThatThrownBy(ingestor::ingest).isInstanceOf(CdcRecordConversionException.class);
    }

    private static CdcRangeIngestSpec spec(CdcTaskRange... ranges) {
        return new CdcRangeIngestSpec("stream", "checkpoint", SOURCE, List.of(ranges),
                20, Duration.ofMillis(1), Duration.ofSeconds(1));
    }

    private static SourceRecord record(int partition, long offset, String payload) {
        return new SourceRecord("orders", partition, offset, new byte[]{1},
                payload == null ? null : payload.getBytes(StandardCharsets.UTF_8), 9999999);
    }

    private static final class Reader implements CdcSourceReader {
        private final List<SourceRecord> records;
        private Map<TopicPartitionOffset, Long> seeks = Map.of();
        private boolean polled;

        private Reader(List<SourceRecord> records) { this.records = List.copyOf(records); }

        @Override public Optional<CdcSourceInventory> exactInventory() {
            return Optional.of(new CdcSourceInventory(SOURCE.provider(), SOURCE.incarnation(), List.of(
                    new CdcSourceInventory.PartitionExtent("orders", 0, 0, 30),
                    new CdcSourceInventory.PartitionExtent("orders", 1, 0, 30))));
        }

        @Override public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) { seeks = Map.copyOf(offsets); }

        @Override public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
            if (polled) throw new AssertionError("Admitted range must complete from actual records");
            polled = true;
            return records;
        }

        @Override public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("Range staging cannot acknowledge source offsets");
        }

        @Override public void close() { }
    }
}
