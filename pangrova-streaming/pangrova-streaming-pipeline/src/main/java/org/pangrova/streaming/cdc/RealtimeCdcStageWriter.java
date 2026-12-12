package org.pangrova.streaming.cdc;

import org.pangrova.streaming.exception.RealtimeEventBatchTooLargeException;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.OutOfMemoryException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.data.RealtimeCdcEventStage;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/** Binds the existing positioned CDC ingest path to the connector's exact private staging role. */
@Internal
public final class RealtimeCdcStageWriter {
    private RealtimeCdcStageWriter() {}

    /** The caller owns the admitted task's Arrow allocator and connector staging lease. */
    public static CdcRangeBatchWriter bind(CdcRangeIngestSpec spec, BufferAllocator allocator,
            RealtimeCdcEventStage stage) {
        return new Writer(spec, allocator, stage);
    }

    private static final class Writer implements PositionedCdcRangeWriter {
        private final CdcRangeIngestSpec spec;
        private final BufferAllocator allocator;
        private final RealtimeCdcEventStage stage;
        private final Map<TopicPartitionOffset, List<CdcTaskRange>> ranges;

        private Writer(CdcRangeIngestSpec spec, BufferAllocator allocator, RealtimeCdcEventStage stage) {
            this.spec = Objects.requireNonNull(spec, "admitted CDC task ranges");
            this.allocator = Objects.requireNonNull(allocator, "task-owned Arrow allocator");
            this.stage = Objects.requireNonNull(stage, "bound private stage role");
            ranges = spec.ranges().stream().collect(Collectors.groupingBy(CdcTaskRange::partitionKey));
        }

        @Override
        public boolean coalescesShortPolls() {
            // Independent event rows retain complete source records. Business MERGE remains ordered separately.
            return true;
        }

        @Override
        public List<byte[]> writePositionedBatch(List<CdcPositionedRecord> records) {
            if (records.isEmpty()) return List.of(requireReceipt(stage.empty()));
            Map<CdcTaskRange, List<CdcPositionedRecord>> intervals = new LinkedHashMap<>();
            for (var record : records) {
                var key = new TopicPartitionOffset(record.topic(), record.partition());
                if (!record.source().equals(spec.physicalSource()) || !ranges.containsKey(key)) {
                    throw new IllegalArgumentException("Realtime event differs from its admitted source partition");
                }
                var range = ranges.get(key).stream().filter(value -> value.contains(record.offset())).findFirst()
                        .orElseThrow(() -> new IllegalArgumentException(
                                "Realtime event differs from its exact admitted source interval"));
                intervals.computeIfAbsent(range, ignored -> new ArrayList<>()).add(record);
            }
            List<byte[]> receipts = new ArrayList<>();
            for (var interval : intervals.values()) encodeAndStage(interval, receipts);
            return List.copyOf(receipts);
        }

        private void encodeAndStage(List<CdcPositionedRecord> records, List<byte[]> receipts) {
            var first = records.get(0);
            byte[] ipc;
            try {
                ipc = RealtimeEventArrowBatch.encode(first.shardId(), records, allocator, spec.bufferBudget());
            } catch (RealtimeEventBatchTooLargeException | OutOfMemoryException tooLarge) {
                // Split only the not-yet-transferred Arrow fragment. Preserve each complete source record
                // and its decode ordinal; do not retry or repeat any external stage operation here.
                if (records.size() == 1) throw tooLarge;
                int midpoint = records.size() / 2;
                encodeAndStage(records.subList(0, midpoint), receipts);
                encodeAndStage(records.subList(midpoint, records.size()), receipts);
                return;
            } catch (IOException impossible) {
                throw new UncheckedIOException("Cannot encode the exact realtime Arrow event fragment", impossible);
            }
            int rows = records.stream().mapToInt(record -> record.envelopes().size()).sum();
            var last = records.get(records.size() - 1);
            var batch = new RealtimeCdcEventStage.Batch(first.source(), first.topic(), first.partition(),
                    first.shardId(), first.offset(), Math.addExact(last.offset(), 1), rows, ipc);
            receipts.add(requireReceipt(stage.stage(batch)));
        }

        private static byte[] requireReceipt(byte[] receipt) {
            if (receipt == null || receipt.length == 0) {
                throw new IllegalStateException("Realtime event staging returned no exact connector receipt");
            }
            return receipt.clone();
        }
    }
}
