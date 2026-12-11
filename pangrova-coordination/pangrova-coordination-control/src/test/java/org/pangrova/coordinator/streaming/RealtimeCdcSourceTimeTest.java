package org.pangrova.coordinator.streaming;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.data.RealtimeCdcEventStage;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.cdc.CdcRangeIngestSpec;
import org.pangrova.streaming.cdc.CdcRangeIngestor;
import org.pangrova.streaming.cdc.CdcTaskRange;
import org.pangrova.streaming.cdc.RealtimeCdcStageWriter;
import org.pangrova.streaming.format.debezium.DebeziumJsonConverter;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises the actual schema-bearing decoder, bounded ingest and typed event stage together. */
class RealtimeCdcSourceTimeTest {
    private static final CdcSourceIncarnation SOURCE = new CdcSourceIncarnation("fixture", "fixture-source");
    private static final long MILLI = 45_296_123;
    private static final long MICRO = 45_296_123_456L;
    private static final long NANO = 45_296_123_456_789L;

    @Test
    void originalPositionedUpdatePreservesDeclaredTimeUnitsInEachStagedImage() throws IOException {
        var record = new SourceRecord("orders", 0, 10, null, message(), 0);
        var reader = new Reader(record);
        var range = new CdcTaskRange("orders", 0, 10, 11);
        var spec = new CdcRangeIngestSpec("events", "epoch", SOURCE, List.of(range),
                2, Duration.ofMillis(1), Duration.ofSeconds(1));
        List<RealtimeCdcEventStage.Batch> batches = new ArrayList<>();
        var stage = new RealtimeCdcEventStage() {
            @Override public byte[] stage(Batch batch) {
                batches.add(batch);
                return new byte[]{1};
            }
            @Override public byte[] empty() { throw new AssertionError("Expected a real typed event"); }
            @Override public void close() { }
        };
        try (var allocator = new RootAllocator(8L * 1024 * 1024); stage; reader) {
            var writer = RealtimeCdcStageWriter.bind(spec, allocator, stage);
            var result = new CdcRangeIngestor(spec, reader, new DebeziumJsonConverter(), writer, () -> false).ingest();
            assertThat(result.consumedRecordCount()).isOne();
            assertThat(result.decodedEnvelopeCount()).isOne();
            assertThat(result.commitFragments()).containsExactly(new byte[]{1});
            assertThat(reader.seeks).containsExactlyEntriesOf(Map.of(range.partitionKey(), 10L));
            assertThat(batches).hasSize(1);
            var batch = batches.get(0);
            assertThat(batch.source()).isEqualTo(SOURCE);
            assertThat(batch.firstOffset()).isEqualTo(range.startOffset());
            assertThat(batch.lastOffsetExclusive()).isEqualTo(range.endOffset());
            var ipc = batch.ipc();
            byte[] bytes = new byte[ipc.remaining()];
            ipc.get(bytes);
            assertThat(batch.sha256()).isEqualTo(Sha256Digests.sha256Hex(bytes));
            try (var input = new ArrowStreamReader(new ByteArrayInputStream(bytes), allocator)) {
                assertThat(input.loadNextBatch()).isTrue();
                var root = input.getVectorSchemaRoot();
                assertThat(root.getRowCount()).isOne();
                assertThat(root.getVector("operation").getObject(0).toString()).isEqualTo("UPDATE");
                assertThat(root.getVector("source_record_sha256").getObject(0).toString())
                        .isEqualTo(Sha256Digests.sha256Hex(record.value()));
                verifyImage(((VarBinaryVector) root.getVector("before_image")).get(0), 0, allocator);
                verifyImage(((VarBinaryVector) root.getVector("after_image")).get(0), 1, allocator);
                assertThat(input.loadNextBatch()).isFalse();
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    private static void verifyImage(byte[] bytes, int step, RootAllocator allocator) throws IOException {
        try (var image = new ArrowStreamReader(new ByteArrayInputStream(bytes), allocator)) {
            assertThat(image.loadNextBatch()).isTrue();
            var root = image.getVectorSchemaRoot();
            assertThat(((TimeMilliVector) root.getVector("milli")).get(0)).isEqualTo((int) MILLI + step);
            assertThat(((TimeMicroVector) root.getVector("micro")).get(0)).isEqualTo(MICRO + step);
            assertThat(((TimeNanoVector) root.getVector("nano")).get(0)).isEqualTo(NANO + step);
            assertThat(image.loadNextBatch()).isFalse();
        }
    }

    private static byte[] message() {
        String fields = """
                [{"type":"int32","optional":false,"name":"io.debezium.time.Time","field":"milli"},
                 {"type":"int64","optional":false,"name":"io.debezium.time.MicroTime","field":"micro"},
                 {"type":"int64","optional":false,"name":"io.debezium.time.NanoTime","field":"nano"}]
                """;
        return """
                {"schema":{"type":"struct","fields":[
                    {"type":"struct","optional":true,"field":"before","fields":%s},
                    {"type":"struct","optional":true,"field":"after","fields":%s}]},
                 "payload":{"before":{"milli":%d,"micro":%d,"nano":%d},
                            "after":{"milli":%d,"micro":%d,"nano":%d},"op":"u",
                            "source":{"db":"raw","table":"orders","ts_ms":1700000000000}}}
                """.formatted(fields, fields, MILLI, MICRO, NANO, MILLI + 1, MICRO + 1, NANO + 1)
                .getBytes(StandardCharsets.UTF_8);
    }

    private static final class Reader implements CdcSourceReader {
        private final SourceRecord record;
        private Map<TopicPartitionOffset, Long> seeks = Map.of();
        private boolean polled;

        private Reader(SourceRecord record) { this.record = record; }
        @Override public Optional<CdcSourceInventory> exactInventory() {
            return Optional.of(new CdcSourceInventory(SOURCE.provider(), SOURCE.incarnation(), List.of(
                    new CdcSourceInventory.PartitionExtent("orders", 0, 0, 11))));
        }
        @Override public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) { seeks = Map.copyOf(offsets); }
        @Override public List<SourceRecord> pollBatch(int maximum, Duration timeout) {
            if (polled) throw new AssertionError("Expected one complete original range");
            polled = true;
            return List.of(record);
        }
        @Override public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("Staging does not acknowledge offsets");
        }
        @Override public void close() { }
    }
}
