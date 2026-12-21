package org.pangrova.streaming.cdc;

import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.streaming.api.cdc.CdcDecodedRecord;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence;
import org.pangrova.streaming.api.enums.CdcSourceScalarType;
import org.pangrova.common.crypto.Sha256Digests;

import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.SourceUnavailableException;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.exception.CdcIngestCancelledException;
import org.pangrova.streaming.api.source.CdcBufferBudget;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.CdcTraversedPosition;
import org.pangrova.streaming.api.source.SourceRecord;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcRangeIngestorTest {
    private static final CdcSourceIncarnation SOURCE = new CdcSourceIncarnation("fixture", "fixture-physical-source");

    private static final CdcRecordConverter CONVERTER = new CdcRecordConverter() {
        @Override
        public String formatId() {
            return "fixture";
        }

        @Override
        public CdcDecodedRecord decode(SourceRecord record) {
            byte[] payload = record.value();
            return CdcDecodedRecord.data(java.util.List.of(new CdcEnvelope(CdcOperation.INSERT, "target",
                    null, CdcRow.of(Map.of("payload", new String(payload, StandardCharsets.UTF_8))),
                    java.util.Optional.of(Instant.EPOCH), 0, Map.of())));
        }
    };

    @Test
    void ingestsOnlyAdmittedRangesAndNeverAcknowledgesSourceOffsets() {
        BatchReader reader = new BatchReader(List.of(
                List.of(record("orders", 0, 9), record("orders", 0, 10),
                        record("orders", 0, 11), record("orders", 0, 14)),
                List.of(record("orders", 1, 20), record("orders", 1, 21),
                        record("orders", 1, 22)),
                List.of(record("other", 0, 0))));
        List<List<CdcEnvelope>> written = new ArrayList<>();
        CdcRangeIngestor ingestor = new CdcRangeIngestor(
                spec(), reader, CONVERTER, envelopes -> {
                    written.add(List.copyOf(envelopes));
                    return List.of(new byte[]{(byte) written.size()});
                }, () -> false);

        CdcRangeIngestResult result = ingestor.ingest();

        assertThat(reader.seeks).containsExactlyInAnyOrderEntriesOf(Map.of(
                new TopicPartitionOffset("orders", 0), 10L,
                new TopicPartitionOffset("orders", 1), 20L));
        assertThat(reader.commits).isZero();
        assertThat(result.consumedRecordCount()).isEqualTo(4);
        assertThat(result.decodedEnvelopeCount()).isEqualTo(4);
        assertThat(result.commitFragments()).containsExactly(
                new byte[]{1}, new byte[]{2});
        assertThat(written).hasSize(2);
        assertThat(written.get(0).stream()
                .map(envelope -> envelope.after().getString("payload")).toList())
                .containsExactly("10", "11");
        assertThat(written.get(1).stream()
                .map(envelope -> envelope.after().getString("payload")).toList())
                .containsExactly("20", "21");
    }

    @Test
    void privatePositionedStagingRetainsCompleteRecordPositionsAcrossPolls() {
        var reader = new BatchReader(List.of(
                List.of(record("orders", 0, 10), record("orders", 1, 20)),
                List.of(record("orders", 0, 13), record("orders", 1, 21))));
        List<CdcPositionedRecord> positioned = new ArrayList<>();
        PositionedCdcRangeWriter writer = records -> {
            positioned.addAll(records);
            return List.of(new byte[]{1});
        };
        List<CdcOperation> scopedOperations = new ArrayList<>();
        var scope = ScopedCdcRangeWriter.restrict(writer, operation -> {
            scopedOperations.add(operation);
            return operation == CdcOperation.INSERT;
        });
        var result = new CdcRangeIngestor(spec(), reader, multiChangeConverter(),
                scope, () -> false).ingest();
        assertThat(scopedOperations).hasSize(8).containsOnly(CdcOperation.INSERT);

        assertThat(positioned).extracting(CdcPositionedRecord::source).containsOnly(SOURCE);
        assertThat(positioned).extracting(CdcPositionedRecord::topic).containsOnly("orders");
        assertThat(positioned).extracting(CdcPositionedRecord::partition).containsExactly(0, 1, 0, 1);
        assertThat(positioned).extracting(CdcPositionedRecord::offset).containsExactly(10L, 20L, 13L, 21L);
        assertThat(positioned.get(0).eventId(0))
                .isEqualTo("fca10d5cd253f6fa4cca2cecfd0d439f1822c49df0356b891adaae37052ba567");
        assertThat(positioned.get(0).eventId(1))
                .isEqualTo("88d8ba3dd96d3509976aa9a107599ed63c787b1d7b0cdf5c99aa8e9e1a4ffe98");
        assertThat(positioned.get(0).shardId()).isEqualTo(positioned.get(2).shardId());
        assertThat(positioned.get(0).shardId()).isNotEqualTo(positioned.get(1).shardId());
        assertThat(positioned.get(0).envelopes()).extracting(row -> row.after().getString("payload"))
                .containsExactly("10-first", "10-second");
        assertThat(positioned.stream().flatMap(record -> record.envelopes().stream()).toList())
                .extracting(row -> row.after().getString("payload"))
                .containsExactly("10-first", "10-second", "20-first", "20-second",
                        "13-first", "13-second", "21-first", "21-second");
        assertThat(result.consumedRecordCount()).isEqualTo(4);
        assertThat(result.decodedEnvelopeCount()).isEqualTo(8);
        assertThat(reader.commits).isZero();
    }

    @Test
    void singleRangePreservesDeclaredWireKeysAcrossTheExistingScopedStaging() {
        var reader = new BatchReader(List.of(List.of(new SourceRecord("orders", 0, 10,
                new byte[]{7}, new byte[]{'a'}, 0)), List.of(new SourceRecord("orders", 0, 11,
                    new byte[]{8}, new byte[]{'b'}, 0))));
        List<CdcPositionedRecord> received = new ArrayList<>();
        var converter = new CdcRecordConverter() {
            @Override public String formatId() { return CONVERTER.formatId(); }
            @Override public CdcDecodedRecord decode(SourceRecord source) { return CONVERTER.decode(source); }
            @Override public Optional<CdcDeclaredSourceEvidence.TransportKey> observeDeclaredTransportKey(
                    SourceRecord source) {
                String digest = Sha256Digests.sha256Hex(source.key());
                return Optional.of(new CdcDeclaredSourceEvidence.TransportKey(Optional.empty(), digest, digest,
                        List.of(new CdcDeclaredSourceEvidence.KeyField("id", CdcSourceScalarType.INT8, false,
                                source.key()[0]))));
            }
            @Override public CdcDeclaredSourceEvidence observeDeclaredSourceEvidence(SourceRecord source) {
                throw new AssertionError("Key-only staging has no reason to traverse the value again");
            }
        };
        var writer = new CdcRangeBatchWriter() {
            @Override public boolean requiresSingleRange() { return true; }
            @Override public List<byte[]> writeBatch(List<CdcEnvelope> ignored) {
                throw new AssertionError("Expected original ordered range");
            }
            @Override public Optional<OrderedRange> openOrderedRange() {
                return Optional.of(new PositionedCdcRangeWriter.PositionedOrderedRange() {
                    @Override public boolean observesDeclaredKeys() { return true; }
                    @Override public boolean observesImageSchemas() { return false; }
                    @Override public void appendPositioned(List<CdcPositionedRecord> records) {
                        received.addAll(records);
                    }
                    @Override public List<byte[]> finish() { return List.of(new byte[]{1}); }
                    @Override public void close() { }
                });
            }
        };
        var admitted = ScopedCdcRangeWriter.restrict(writer, operation -> operation == CdcOperation.INSERT);
        var result = new CdcRangeIngestor(orderedSpec(), reader, converter, admitted, () -> false).ingest();
        assertThat(received).extracting(CdcPositionedRecord::offset).containsExactly(10L, 11L);
        assertThat(received).extracting(record -> record.declaredSource().transportKey().orElseThrow()
                .fields().get(0).value()).containsExactly((byte) 7, (byte) 8);
        assertThat(received).extracting(CdcPositionedRecord::imageSchema).containsOnly(Optional.empty());
        assertThat(received).extracting(record -> record.declaredSource().transaction())
                .containsOnly(Optional.empty());
        assertThat(result.commitFragments()).containsExactly(new byte[]{1});
        assertThat(reader.commits).isZero();
    }

    @Test
    void realtimeStageConsumesTheSameBoundSourceAndReturnsOnlyTypedStageReceipts() throws java.io.IOException {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10), record("orders", 1, 20)),
                List.of(record("orders", 0, 13), record("orders", 1, 21))));
        var imageType = new org.pangrova.types.DeclaredType(
                org.pangrova.types.primitive.VarcharType.UNBOUNDED.getTypeSignature(), false, List.of());
        var declaration = new org.pangrova.types.DeclaredType(new org.pangrova.types.TypeSignature("ROW", List.of(
                org.pangrova.types.TypeSignature.TypeParameter.ofNamedType("payload", imageType.signature()))),
                true, List.of(imageType));
        var converter = new CdcRecordConverter() {
            @Override public String formatId() { return CONVERTER.formatId(); }
            @Override public CdcDecodedRecord decode(SourceRecord source) { return CONVERTER.decode(source); }
            @Override public Optional<org.pangrova.streaming.api.cdc.CdcSourceImageSchema> observeImageSchema(
                    SourceRecord source) {
                String digest = org.pangrova.common.crypto.Sha256Digests.sha256Hex(source.value());
                var pair = new org.pangrova.streaming.api.cdc.CdcSourceImageSchema.Images(declaration, declaration);
                return Optional.of(new org.pangrova.streaming.api.cdc.CdcSourceImageSchema(digest, digest, List.of(pair)));
            }
        };
        List<org.pangrova.connector.api.data.RealtimeCdcEventStage.Batch> staged = new ArrayList<>();
        var eventStage = new org.pangrova.connector.api.data.RealtimeCdcEventStage() {
            @Override public byte[] stage(Batch batch) {
                staged.add(batch);
                return new byte[]{(byte) staged.size()};
            }
            @Override public byte[] empty() { return new byte[]{0}; }
            @Override public void close() {}
        };
        var eventSpec = new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 0, 10, 11), new CdcTaskRange("orders", 0, 13, 14),
                        new CdcTaskRange("orders", 1, 20, 22)), 10, Duration.ofMillis(1), Duration.ofSeconds(1));
        try (var allocator = new org.apache.arrow.memory.RootAllocator(8L * 1024 * 1024)) {
            var writer = RealtimeCdcStageWriter.bind(eventSpec, allocator, eventStage);
            var ingested = new CdcRangeIngestor(eventSpec, reader, converter, writer, () -> false).ingest();
            assertThat(ingested.decodedEnvelopeCount()).isEqualTo(4);
            assertThat(staged).extracting(batch -> batch.partition()).containsExactly(0, 1, 0);
            assertThat(staged).extracting(batch -> batch.rows()).containsExactly(1, 2, 1);
            assertThat(staged).extracting(batch -> batch.firstOffset()).containsExactly(10L, 20L, 13L);
            assertThat(staged).extracting(batch -> batch.lastOffsetExclusive()).containsExactly(11L, 22L, 14L);
            assertThat(ingested.commitFragments()).containsExactly(new byte[]{1}, new byte[]{2}, new byte[]{3});
            assertThat(reader.commits).isZero();
            for (var batch : staged) {
                var data = batch.ipc();
                byte[] bytes = new byte[data.remaining()];
                data.get(bytes);
                assertThat(batch.sha256()).isEqualTo(org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes));
                try (var ipc = new org.apache.arrow.vector.ipc.ArrowStreamReader(
                        new java.io.ByteArrayInputStream(bytes), allocator)) {
                    assertThat(ipc.loadNextBatch()).isTrue();
                    assertThat(ipc.getVectorSchemaRoot().getRowCount()).isEqualTo(batch.rows());
                    assertThat(ipc.loadNextBatch()).isFalse();
                }
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    @Test
    void privatePositionedOrderedRangeKeepsOneOriginalTypedReceipt() {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10)),
                List.of(record("orders", 0, 11))));
        List<CdcPositionedRecord> staged = new ArrayList<>();
        var finished = new AtomicBoolean();
        var closed = new AtomicBoolean();
        PositionedCdcRangeWriter writer = new PositionedCdcRangeWriter() {
            @Override
            public List<byte[]> writePositionedBatch(List<CdcPositionedRecord> records) {
                throw new AssertionError("Ordered range must use one original staging session");
            }

            @Override
            public boolean requiresSingleRange() {
                return true;
            }

            @Override
            public Optional<OrderedRange> openOrderedRange() {
                return Optional.of(new PositionedOrderedRange() {
                    @Override
                    public void appendPositioned(List<CdcPositionedRecord> records) {
                        staged.addAll(records);
                    }

                    @Override
                    public List<byte[]> finish() {
                        finished.set(true);
                        return List.of(new byte[]{1});
                    }

                    @Override
                    public void close() {
                        closed.set(true);
                    }
                });
            }
        };
        List<CdcOperation> scopedOperations = new ArrayList<>();
        var scope = ScopedCdcRangeWriter.restrict(writer, operation -> {
            scopedOperations.add(operation);
            return operation == CdcOperation.INSERT;
        });
        var result = new CdcRangeIngestor(orderedSpec(), reader, multiChangeConverter(),
                scope, () -> false).ingest();
        assertThat(scopedOperations).hasSize(4).containsOnly(CdcOperation.INSERT);

        assertThat(staged).extracting(CdcPositionedRecord::offset).containsExactly(10L, 11L);
        assertThat(staged).allSatisfy(record -> assertThat(record.envelopes()).hasSize(2));
        assertThat(result.commitFragments()).containsExactly(new byte[]{1});
        assertThat(result.decodedEnvelopeCount()).isEqualTo(4);
        assertThat(finished).isTrue();
        assertThat(closed).isTrue();
        assertThat(reader.commits).isZero();
    }

    private static CdcRecordConverter multiChangeConverter() {
        return new CdcRecordConverter() {
            @Override
            public String formatId() {
                return CONVERTER.formatId();
            }

            @Override
            public CdcDecodedRecord decode(SourceRecord record) {
                return CdcDecodedRecord.data(List.of(change(record, "first"), change(record, "second")));
            }
        };
    }

    private static CdcEnvelope change(SourceRecord record, String ordinal) {
        return new CdcEnvelope(CdcOperation.INSERT, "target", null,
                CdcRow.of(Map.of("payload", record.offset() + "-" + ordinal)),
                Optional.of(Instant.EPOCH), 0, Map.of());
    }

    @Test
    void nonQualifiedPositionsDoNotInferSourceDeclarations() {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10),
                record("orders", 0, 13))));
        List<CdcPositionedRecord> observed = new ArrayList<>();
        PositionedCdcRangeWriter writer = records -> {
            observed.addAll(records);
            return List.of(new byte[]{1});
        };
        var result = new CdcRangeIngestor(oneRange(), reader, CONVERTER, writer, () -> false).ingest();
        assertThat(observed).hasSize(2).allSatisfy(record -> assertThat(record.imageSchema()).isEmpty());
        assertThat(result.decodedEnvelopeCount()).isEqualTo(2);
        assertThat(reader.commits).isZero();
    }

    @Test
    void explicitAppendCoalescesShortPollsOnlyWithinTheOriginalRecordBudget() {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10)),
                List.of(record("orders", 0, 11)), List.of(record("orders", 0, 12)),
                List.of(record("orders", 0, 13)), List.of(record("orders", 0, 14))));
        var spec = new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 0, 10, 15)),
                3, Duration.ofMillis(1), Duration.ofSeconds(1));
        var writer = new RecordingAppendWriter();
        reader.pollObserver = ignored -> {
            if (reader.nextBatch == 3) {
                assertThat(writer.pages).containsExactly(List.of("10", "11", "12"));
            }
        };
        var result = new CdcRangeIngestor(spec, reader, CONVERTER, writer, () -> false).ingest();
        assertThat(writer.pages).containsExactly(List.of("10", "11", "12"), List.of("13", "14"));
        assertThat(result.consumedRecordCount()).isEqualTo(5);
        assertThat(result.commitFragments()).containsExactly(new byte[]{1}, new byte[]{2});
        assertThat(reader.commits).isZero();
    }

    @Test
    void explicitAppendFlushesShortPollsBeforeExceedingTheOriginalPayloadBudget() {
        var reader = new BatchReader(List.of(
                List.of(record("orders", 0, 10)), List.of(record("orders", 0, 11)),
                List.of(record("orders", 0, 12))));
        var spec = new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 0, 10, 13)),
                10, Duration.ofMillis(1), Duration.ofSeconds(1), new CdcBufferBudget(4, 1024));
        var writer = new RecordingAppendWriter();
        var result = new CdcRangeIngestor(spec, reader, CONVERTER, writer, () -> false).ingest();

        assertThat(writer.pages).containsExactly(List.of("10", "11"), List.of("12"));
        assertThat(result.consumedRecordCount()).isEqualTo(3);
        assertThat(result.commitFragments()).containsExactly(new byte[]{1}, new byte[]{2});
        assertThat(reader.commits).isZero();
    }

    private static final class RecordingAppendWriter implements CdcRangeBatchWriter {
        private final List<List<String>> pages = new ArrayList<>();

        @Override
        public boolean coalescesShortPolls() {
            return true;
        }

        @Override
        public List<byte[]> writeBatch(List<CdcEnvelope> rows) {
            pages.add(rows.stream().map(envelope -> envelope.after().getString("payload")).toList());
            return List.of(new byte[]{(byte) pages.size()});
        }
    }

    @Test
    void pausesPartitionOnlyAfterEveryAdmittedRangeIsComplete() {
        var first = new TopicPartitionOffset("orders", 0);
        var second = new TopicPartitionOffset("orders", 1);
        var reader = new BatchReader(List.of(
                List.of(record("orders", 0, 10)),
                List.of(record("orders", 0, 12), record("orders", 0, 13)),
                List.of(record("orders", 1, 20), record("orders", 1, 21))));
        var spec = new CdcRangeIngestSpec("stream", "epoch", SOURCE, List.of(
                new CdcTaskRange("orders", 0, 10, 11), new CdcTaskRange("orders", 0, 12, 14),
                new CdcTaskRange("orders", 1, 20, 22)), 2, Duration.ofMillis(10), Duration.ofSeconds(1));
        reader.pollObserver = ignored -> {
            if (reader.nextBatch == 1) {
                assertThat(reader.paused).isEmpty();
            } else if (reader.nextBatch == 2) {
                assertThat(reader.paused).containsExactly(first);
            }
        };
        var result = new CdcRangeIngestor(spec, reader, CONVERTER,
                rows -> List.of(new byte[]{1}), () -> false).ingest();

        assertThat(result.consumedRecordCount()).isEqualTo(5);
        assertThat(reader.seeks).containsExactlyInAnyOrderEntriesOf(Map.of(first, 10L, second, 20L));
        assertThat(reader.paused).containsExactly(first);
        assertThat(reader.commits).isZero();
    }

    @Test
    void positiveTraversalCanPauseACompletedEmptyPartition() {
        var first = new TopicPartitionOffset("orders", 0);
        var reader = new BatchReader(List.of(List.of(), List.of(record("orders", 1, 20),
                record("orders", 1, 21))), List.of(
                        Map.of(first, new CdcTraversedPosition(10, 14, 0, 30)), Map.of()));
        reader.pollObserver = ignored -> {
            if (reader.nextBatch == 1) {
                assertThat(reader.paused).containsExactly(first);
            }
        };
        var result = new CdcRangeIngestor(spec(), reader, CONVERTER,
                rows -> List.of(new byte[]{1}), () -> false).ingest();

        assertThat(result.consumedRecordCount()).isEqualTo(2);
        assertThat(reader.paused).containsExactly(first);
        assertThat(reader.commits).isZero();
    }

    @Test
    void cancellationStopsBeforeAnotherPollAndReturnsNoSyntheticSuccess() {
        AtomicBoolean written = new AtomicBoolean();
        BatchReader reader = new BatchReader(List.of(
                List.of(record("orders", 0, 10), record("orders", 0, 14)),
                List.of(record("orders", 1, 20), record("orders", 1, 22))));
        CdcRangeIngestor ingestor = new CdcRangeIngestor(
                spec(), reader, CONVERTER, envelopes -> {
                    written.set(true);
                    return List.of(new byte[]{1});
                }, written::get);

        assertThatThrownBy(ingestor::ingest)
                .isInstanceOf(CdcIngestCancelledException.class);
        assertThat(written).isTrue();
        assertThat(reader.commits).isZero();
    }

    @Test
    void orderedRangeStagesOneFragmentAcrossPollBoundaries() {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10)),
                List.of(record("orders", 0, 11))));
        List<List<CdcEnvelope>> staged = new ArrayList<>();
        var ingestor = new CdcRangeIngestor(new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 0, 10, 12)),
                1, Duration.ofMillis(1), Duration.ofSeconds(1)),
                reader, CONVERTER, batch -> {
                    staged.add(batch);
                    return List.of(new byte[]{1});
                }, () -> false);

        assertThat(ingestor.ingest(true).commitFragments()).containsExactly(new byte[]{1});
        assertThat(staged).singleElement().satisfies(batch -> assertThat(batch)
                .extracting(envelope -> envelope.after().getString("payload")).containsExactly("10", "11"));
        assertThat(reader.commits).isZero();
    }

    @Test
    void orderedRangeStreamsEveryPollBeforeTheNextReadAndFinishesOnce() {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10)),
                List.of(record("orders", 0, 11))));
        var writer = new RecordingOrderedWriter();
        reader.pollObserver = ignored -> {
            if (reader.nextBatch == 1) {
                assertThat(writer.values).containsExactly("10");
                assertThat(writer.finishes).isZero();
            }
        };
        var result = new CdcRangeIngestor(orderedSpec(), reader, CONVERTER, writer, () -> false).ingest();

        assertThat(result.commitFragments()).containsExactly(new byte[]{1});
        assertThat(writer.values).containsExactly("10", "11");
        assertThat(writer.opens).isEqualTo(1);
        assertThat(writer.finishes).isEqualTo(1);
        assertThat(writer.closes).isEqualTo(1);
        assertThat(reader.commits).isZero();
    }

    @Test
    void normalOrderedCancellationClosesPartialWriterWithoutFinishing() {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10)),
                List.of(record("orders", 0, 11))));
        var writer = new RecordingOrderedWriter();
        var cancelled = new AtomicBoolean();
        reader.pollObserver = ignored -> {
            if (reader.nextBatch == 1) {
                cancelled.set(true);
            }
        };
        var ingestor = new CdcRangeIngestor(orderedSpec(), reader, CONVERTER, writer, cancelled::get);

        assertThatThrownBy(ingestor::ingest).isInstanceOf(CdcIngestCancelledException.class);
        assertThat(writer.opens).isEqualTo(1);
        assertThat(writer.finishes).isZero();
        assertThat(writer.closes).isEqualTo(1);
        assertThat(reader.commits).isZero();
    }

    @Test
    void cancellationAtThePollBoundaryDoesNotDecodeTheReturnedDelivery() {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10))));
        var writer = new RecordingOrderedWriter();
        var cancelled = new AtomicBoolean();
        reader.pollObserver = ignored -> cancelled.set(true);
        var converter = new CdcRecordConverter() {
            @Override public String formatId() { return CONVERTER.formatId(); }
            @Override public CdcDecodedRecord decode(SourceRecord record) {
                throw new AssertionError("Cancelled delivery must not be decoded");
            }
        };
        assertThatThrownBy(() -> new CdcRangeIngestor(orderedSpec(), reader, converter, writer,
                cancelled::get).ingest()).isInstanceOf(CdcIngestCancelledException.class);
        assertThat(writer.values).isEmpty();
        assertThat(writer.finishes).isZero();
        assertThat(writer.closes).isEqualTo(1);
        assertThat(reader.commits).isZero();
    }

    @Test
    void cancellationDuringDecodingDoesNotDecodeTheNextRecordInTheSamePoll() {
        var cancelled = new AtomicBoolean();
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10), record("orders", 0, 11))));
        var writer = new RecordingAppendWriter();
        var decoded = new ArrayList<Long>();
        var converter = new CdcRecordConverter() {
            @Override public String formatId() { return CONVERTER.formatId(); }
            @Override public CdcDecodedRecord decode(SourceRecord record) {
                decoded.add(record.offset());
                cancelled.set(true);
                return CONVERTER.decode(record);
            }
        };
        assertThatThrownBy(() -> new CdcRangeIngestor(oneRange(), reader, converter, writer,
                cancelled::get).ingest()).isInstanceOf(CdcIngestCancelledException.class);
        assertThat(decoded).containsExactly(10L);
        assertThat(writer.pages).isEmpty();
        assertThat(reader.commits).isZero();
    }

    private static CdcRangeIngestSpec orderedSpec() {
        return new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 0, 10, 12)),
                1, Duration.ofMillis(1), Duration.ofSeconds(1));
    }

    private static final class RecordingOrderedWriter implements CdcRangeBatchWriter {
        private final List<String> values = new ArrayList<>();
        private int opens;
        private int finishes;
        private int closes;

        @Override
        public List<byte[]> writeBatch(List<CdcEnvelope> envelopes) {
            throw new AssertionError("Ordered range must reuse its one writer");
        }

        @Override
        public boolean requiresSingleRange() {
            return true;
        }

        @Override
        public Optional<OrderedRange> openOrderedRange() {
            opens++;
            return Optional.of(new OrderedRange() {
                @Override
                public void append(List<CdcEnvelope> envelopes) {
                    envelopes.forEach(envelope -> values.add(envelope.after().getString("payload")));
                }

                @Override
                public List<byte[]> finish() {
                    finishes++;
                    return List.of(new byte[]{1});
                }

                @Override
                public void close() {
                    closes++;
                }
            });
        }
    }

    @Test
    void pollWaitIsBoundedByRemainingIdleTimeAndResetOnlyOnProgress() {
        var clock = new AtomicLong();
        var reader = new BatchReader(List.of(List.of(), List.of(record("orders", 0, 10)),
                List.of(), List.of(record("orders", 0, 13))));
        reader.pollObserver = timeout -> clock.addAndGet(Math.min(timeout.toNanos(), Duration.ofMillis(6).toNanos()));
        var spec = new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 0, 10, 14)),
                10, Duration.ofMillis(50), Duration.ofMillis(10));
        var result = new CdcRangeIngestor(spec, reader, CONVERTER, rows -> List.of(new byte[]{1}),
                () -> false, clock::get).ingest();

        assertThat(result.consumedRecordCount()).isEqualTo(2);
        assertThat(reader.pollTimeouts).containsExactly(Duration.ofMillis(10), Duration.ofMillis(4),
                Duration.ofMillis(10), Duration.ofMillis(4));
        assertThat(reader.commits).isZero();
    }

    @Test
    void smallerConfiguredPollTimeoutIsPreserved() {
        var clock = new AtomicLong();
        var reader = new BatchReader(List.of(List.of(), List.of(), List.of()));
        reader.pollObserver = timeout -> clock.addAndGet(timeout.toNanos());
        var spec = new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 0, 10, 14)),
                10, Duration.ofMillis(4), Duration.ofMillis(10));
        assertThatThrownBy(() -> new CdcRangeIngestor(spec, reader, CONVERTER,
                rows -> { throw new AssertionError("No completed range"); },
                () -> false, clock::get).ingest())
                .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("idle deadline");
        assertThat(reader.pollTimeouts).containsExactly(Duration.ofMillis(4), Duration.ofMillis(4),
                Duration.ofMillis(2));
        assertThat(reader.commits).isZero();
    }

    @Test
    void truncatedSourceCannotCompleteTheAdmittedRange() {
        LogEndReader reader = new LogEndReader(10L);
        CdcRangeIngestor ingestor = new CdcRangeIngestor(
                new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                        List.of(new CdcTaskRange("orders", 0, 10, 14)),
                        10, Duration.ofMillis(1), Duration.ofSeconds(1)),
                reader, CONVERTER, envelopes -> {
                    throw new AssertionError("Empty range must not write a batch");
                }, () -> false);

        assertThatThrownBy(ingestor::ingest)
                .isInstanceOf(SourceUnavailableException.class)
                .hasMessageContaining("outside its observed physical source");
        assertThat(reader.polls).isZero();
    }

    @Test
    void emptyPollWithAnUnchangedEndWaitsForRecordsAcrossCompactionGaps() {
        var reader = new BatchReader(List.of(List.of(), List.of(record("orders", 0, 12)),
                List.of(), List.of(record("orders", 0, 15))));
        var ingestor = new CdcRangeIngestor(new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 0, 10, 14)),
                10, Duration.ofMillis(1), Duration.ofSeconds(1)),
                reader, CONVERTER, envelopes -> List.of(new byte[]{1}), () -> false);

        var result = ingestor.ingest();

        assertThat(result.consumedRecordCount()).isEqualTo(1);
        assertThat(result.commitFragments()).containsExactly(new byte[]{1});
        assertThat(reader.commits).isZero();
    }

    @Test
    void positiveTraversalCompletesCompactedTailAfterStagingTheActualRows() {
        var key = new TopicPartitionOffset("orders", 0);
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10))),
                List.of(Map.of(key, new CdcTraversedPosition(10, 14, 0, 18))));
        List<List<CdcEnvelope>> written = new ArrayList<>();
        var result = new CdcRangeIngestor(oneRange(), reader, CONVERTER, envelopes -> {
            written.add(List.copyOf(envelopes));
            return List.of(new byte[]{1});
        }, () -> false).ingest();
        assertThat(written).singleElement().satisfies(rows -> assertThat(rows).hasSize(1));
        assertThat(result.consumedRecordCount()).isEqualTo(1);
        assertThat(result.decodedEnvelopeCount()).isEqualTo(1);
        assertThat(result.eventTimeEvidence().ranges()).singleElement().satisfies(evidence -> {
            assertThat(evidence.consumedRecords()).isEqualTo(1);
            assertThat(evidence.earliest()).contains(Instant.EPOCH);
        });
        assertThat(result.commitFragments()).containsExactly(new byte[]{1});
        assertThat(reader.commits).isZero();
    }

    @Test
    void completelyInvisibleRangeFinishesOneTypedEmptyFragmentAndNoEventEvidence() {
        var key = new TopicPartitionOffset("orders", 0);
        var reader = new BatchReader(List.of(List.of(), List.of()),
                List.of(Map.of(key, new CdcTraversedPosition(10, 12, 0, 18)),
                        Map.of(key, new CdcTraversedPosition(12, 14, 0, 18))));
        List<List<CdcEnvelope>> written = new ArrayList<>();
        var result = new CdcRangeIngestor(oneRange(), reader, CONVERTER, envelopes -> {
            written.add(List.copyOf(envelopes));
            return List.of(new byte[]{1});
        }, () -> false).ingest(true);
        assertThat(written).singleElement().satisfies(rows -> assertThat(rows).isEmpty());
        assertThat(result.consumedRecordCount()).isZero();
        assertThat(result.decodedEnvelopeCount()).isZero();
        assertThat(result.commitFragments()).containsExactly(new byte[]{1});
        assertThat(result.eventTimeEvidence().ranges()).singleElement().satisfies(evidence -> {
            assertThat(evidence.consumedRecords()).isZero();
            assertThat(evidence.missingEventTimes()).isZero();
            assertThat(evidence.earliest()).isEmpty();
            assertThat(evidence.latest()).isEmpty();
        });
        assertThat(reader.commits).isZero();
    }

    @Test
    void missingTraversalAndMissingTypedEmptyFragmentCannotSucceed() {
        var noProof = new LogEndReader(14);
        var spec = new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 0, 10, 14)),
                10, Duration.ofMillis(1), Duration.ofMillis(2));
        assertThatThrownBy(() -> new CdcRangeIngestor(spec, noProof, CONVERTER,
                rows -> { throw new AssertionError("No positive traversal"); }, () -> false).ingest())
                .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("idle deadline");
        var key = new TopicPartitionOffset("orders", 0);
        var reader = new BatchReader(List.of(List.of()),
                List.of(Map.of(key, new CdcTraversedPosition(10, 14, 0, 18))));
        assertThatThrownBy(() -> new CdcRangeIngestor(oneRange(), reader, CONVERTER,
                rows -> List.of(), () -> false).ingest())
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("no typed connector commit fragment");
    }

    @Test
    void traversalCannotSkipPriorHistoryOrClaimATruncatedRange() {
        var key = new TopicPartitionOffset("orders", 0);
        var gap = new BatchReader(List.of(List.of()),
                List.of(Map.of(key, new CdcTraversedPosition(12, 14, 0, 18))));
        assertThatThrownBy(() -> new CdcRangeIngestor(oneRange(), gap, CONVERTER,
                rows -> { throw new AssertionError("Incomplete range"); }, () -> false).ingest())
                .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("gap before its admitted cursor");
        var truncated = new BatchReader(List.of(List.of()),
                List.of(Map.of(key, new CdcTraversedPosition(10, 11, 0, 11))));
        assertThatThrownBy(() -> new CdcRangeIngestor(oneRange(), truncated, CONVERTER,
                rows -> { throw new AssertionError("Truncated range"); }, () -> false).ingest())
                .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("below admitted end");
        var other = new BatchReader(List.of(List.of()),
                List.of(Map.of(new TopicPartitionOffset("orders", 1),
                        new CdcTraversedPosition(10, 14, 0, 18))));
        assertThatThrownBy(() -> new CdcRangeIngestor(oneRange(), other, CONVERTER,
                rows -> { throw new AssertionError("Unknown partition"); }, () -> false).ingest())
                .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("partition membership");
    }

    @Test
    void subsequentRecordCannotAppearBehindAnAlreadyProvenExactPosition() {
        var key = new TopicPartitionOffset("orders", 0);
        var reader = new BatchReader(List.of(List.of(), List.of(record("orders", 0, 11))),
                List.of(Map.of(key, new CdcTraversedPosition(10, 12, 0, 18)), Map.of()));
        assertThatThrownBy(() -> new CdcRangeIngestor(oneRange(), reader, CONVERTER,
                rows -> { throw new AssertionError("Contradictory source proof"); }, () -> false).ingest())
                .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("behind its proven read position");
    }

    @Test
    void lateDeliveryWithinOnePollDoesNotBecomeASuccessfulCompactionGap() {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10),
                record("orders", 0, 13), record("orders", 0, 11))));
        var writer = new RecordingAppendWriter();
        assertThatThrownBy(() -> new CdcRangeIngestor(oneRange(), reader, CONVERTER,
                writer, () -> false).ingest()).isInstanceOf(SourceUnavailableException.class)
                .hasMessageContaining("repeated or descending offset");
        assertThat(writer.pages).isEmpty();
        assertThat(reader.commits).isZero();
    }

    @Test
    void repeatAcrossPollsAbortsAnOpenOrderedWriterWithoutARangeReceipt() {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10)),
                List.of(record("orders", 0, 10)), List.of(record("orders", 0, 11))));
        var writer = new RecordingOrderedWriter();
        assertThatThrownBy(() -> new CdcRangeIngestor(orderedSpec(), reader, CONVERTER,
                writer, () -> false).ingest()).isInstanceOf(SourceUnavailableException.class)
                .hasMessageContaining("repeated or descending offset");
        assertThat(writer.values).containsExactly("10");
        assertThat(writer.finishes).isZero();
        assertThat(writer.closes).isEqualTo(1);
        assertThat(reader.commits).isZero();
    }

    @Test
    void interleavedPartitionsWithOffsetGapsKeepIndependentOrdering() {
        var reader = new BatchReader(List.of(List.of(record("orders", 1, 20), record("orders", 0, 10)),
                List.of(record("orders", 1, 21), record("orders", 0, 13))));
        var result = new CdcRangeIngestor(spec(), reader, CONVERTER,
                rows -> List.of(new byte[]{1}), () -> false).ingest();
        assertThat(result.consumedRecordCount()).isEqualTo(4);
        assertThat(result.decodedEnvelopeCount()).isEqualTo(4);
        assertThat(reader.commits).isZero();
    }

    @Test
    void sourceChangeAfterPrivateStagingCannotReturnAnAcceptedFragment() {
        var reader = new BatchReader(List.of(List.of(record("orders", 0, 10),
                record("orders", 0, 13))));
        reader.postIncarnation = "another-fixture-source";
        var staged = new ArrayList<List<CdcEnvelope>>();
        var ingestor = new CdcRangeIngestor(oneRange(), reader, CONVERTER, envelopes -> {
            staged.add(List.copyOf(envelopes));
            return List.of(new byte[]{1});
        }, () -> false);
        assertThatThrownBy(ingestor::ingest).isInstanceOf(SourceUnavailableException.class)
                .hasMessageContaining("physical incarnation differs");
        assertThat(staged).isNotEmpty();
        assertThat(reader.commits).isZero();
        assertThat(reader.observations).isEqualTo(2);
    }

    private static CdcRangeIngestSpec oneRange() {
        return new CdcRangeIngestSpec("stream", "epoch", SOURCE, List.of(new CdcTaskRange("orders", 0, 10, 14)),
                10, Duration.ofMillis(1), Duration.ofSeconds(1));
    }

    @Test
    void ingestsMultipleDisjointIntervalsOnOnePartition() {
        BatchReader reader = new BatchReader(List.of(List.of(
                record("orders", 0, 10), record("orders", 0, 11),
                record("orders", 0, 15), record("orders", 0, 16))));
        CdcRangeIngestor ingestor = new CdcRangeIngestor(
                new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                        List.of(new CdcTaskRange("orders", 0, 10, 12),
                                new CdcTaskRange("orders", 0, 15, 17)),
                        10, Duration.ofMillis(1), Duration.ofSeconds(1)),
                reader, CONVERTER, envelopes -> List.of(new byte[]{1}), () -> false);

        CdcRangeIngestResult result = ingestor.ingest();

        assertThat(result.consumedRecordCount()).isEqualTo(4);
        assertThat(reader.seeks).containsExactly(
                Map.entry(new TopicPartitionOffset("orders", 0), 10L));
    }

    @Test
    void manyOrderedDisjointRangesKeepEveryOriginalReceiptAndRow() {
        List<CdcTaskRange> ranges = new ArrayList<>();
        List<SourceRecord> records = new ArrayList<>();
        List<String> expected = new ArrayList<>();
        for (int group = 0; group < 128; group++) {
            long start = 10L + group * 4L;
            ranges.add(new CdcTaskRange("orders", 0, start, start + 3));
            for (long offset = start; offset <= start + 3; offset++) {
                records.add(record("orders", 0, offset));
                if (offset < start + 3) expected.add(Long.toString(offset));
            }
        }
        List<List<SourceRecord>> batches = new ArrayList<>();
        for (int start = 0; start < records.size(); start += 32) {
            batches.add(List.copyOf(records.subList(start, Math.min(start + 32, records.size()))));
        }
        var reader = new BatchReader(batches, List.of(), 522);
        List<String> written = new ArrayList<>();
        var result = new CdcRangeIngestor(new CdcRangeIngestSpec("stream", "epoch", SOURCE, ranges,
                32, Duration.ofMillis(1), Duration.ofSeconds(1)), reader, CONVERTER, envelopes -> {
            envelopes.forEach(envelope -> written.add(envelope.after().getString("payload")));
            return List.of(new byte[]{1});
        }, () -> false).ingest();

        assertThat(written).containsExactlyElementsOf(expected);
        assertThat(result.consumedRecordCount()).isEqualTo(384);
        assertThat(result.decodedEnvelopeCount()).isEqualTo(384);
        assertThat(result.commitFragments()).hasSize(batches.size());
        var evidence = result.eventTimeEvidence().ranges();
        assertThat(evidence).hasSize(ranges.size());
        for (int index = 0; index < ranges.size(); index++) {
            var actual = evidence.get(index);
            var expectedRange = ranges.get(index);
            assertThat(actual.range().startOffset()).isEqualTo(expectedRange.startOffset());
            assertThat(actual.range().endOffset()).isEqualTo(expectedRange.endOffset());
            assertThat(actual.consumedRecords()).isEqualTo(3);
            assertThat(actual.decodedEnvelopes()).isEqualTo(3);
        }
        assertThat(reader.seeks).containsExactly(
                Map.entry(new TopicPartitionOffset("orders", 0), 10L));
        assertThat(reader.commits).isZero();
    }

    @Test
    void rejectsOverlappingIntervalsOnOnePartition() {
        assertThatThrownBy(() -> new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 0, 10, 25),
                        new CdcTaskRange("orders", 0, 20, 30)),
                10, Duration.ofMillis(1), Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static CdcRangeIngestSpec spec() {
        return new CdcRangeIngestSpec("stream", "epoch", SOURCE,
                List.of(new CdcTaskRange("orders", 1, 20, 22),
                        new CdcTaskRange("orders", 0, 10, 14)),
                10, Duration.ofMillis(1), Duration.ofSeconds(1));
    }

    private static SourceRecord record(String topic, int partition, long offset) {
        return new SourceRecord(topic, partition, offset, null,
                Long.toString(offset).getBytes(StandardCharsets.UTF_8), 0L);
    }

    private static final class LogEndReader implements CdcSourceReader {
        private final long endOffset;
        private int polls;

        private LogEndReader(long endOffset) {
            this.endOffset = endOffset;
        }

        @Override
        public Optional<CdcSourceInventory> exactInventory() {
            return Optional.of(new CdcSourceInventory(SOURCE.provider(), SOURCE.incarnation(),
                    List.of(new CdcSourceInventory.PartitionExtent("orders", 0, 0, endOffset))));
        }

        @Override
        public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
            polls++;
            return List.of();
        }

        @Override
        public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("Worker range ingestion must not acknowledge source offsets");
        }

        @Override
        public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
        }

        @Override
        public Map<TopicPartitionOffset, Long> endOffsets(
                java.util.Collection<TopicPartitionOffset> partitions) {
            Map<TopicPartitionOffset, Long> result = new java.util.HashMap<>();
            partitions.forEach(partition -> result.put(partition, endOffset));
            return Map.copyOf(result);
        }

        @Override
        public void close() {
        }
    }

    private static final class BatchReader implements CdcSourceReader {
        private final List<List<SourceRecord>> batches;
        private final List<Map<TopicPartitionOffset, CdcTraversedPosition>> traversals;
        private final long inventoryEnd;
        private int nextBatch;
        private final List<Duration> pollTimeouts = new ArrayList<>();
        private final List<TopicPartitionOffset> paused = new ArrayList<>();
        private java.util.function.Consumer<Duration> pollObserver = ignored -> {};
        private Map<TopicPartitionOffset, Long> seeks = Map.of();
        private int commits;
        private int observations;
        private String postIncarnation = SOURCE.incarnation();

        @Override
        public Optional<CdcSourceInventory> exactInventory() {
            String incarnation = observations++ == 0 ? SOURCE.incarnation() : postIncarnation;
            return Optional.of(new CdcSourceInventory(SOURCE.provider(), incarnation, List.of(
                    new CdcSourceInventory.PartitionExtent("orders", 0, 0, inventoryEnd),
                    new CdcSourceInventory.PartitionExtent("orders", 1, 0, 30))));
        }

        private BatchReader(List<List<SourceRecord>> batches) {
            this(batches, List.of());
        }

        private BatchReader(List<List<SourceRecord>> batches,
                List<Map<TopicPartitionOffset, CdcTraversedPosition>> traversals) {
            this(batches, traversals, 30);
        }

        private BatchReader(List<List<SourceRecord>> batches,
                List<Map<TopicPartitionOffset, CdcTraversedPosition>> traversals, long inventoryEnd) {
            this.batches = List.copyOf(batches);
            this.traversals = List.copyOf(traversals);
            this.inventoryEnd = inventoryEnd;
        }

        @Override
        public Map<TopicPartitionOffset, CdcTraversedPosition> traversedPositions(
                java.util.Collection<TopicPartitionOffset> partitions) {
            return traversals.isEmpty() ? Map.of() : traversals.get(nextBatch - 1);
        }

        @Override
        public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
            if (nextBatch >= batches.size()) {
                throw new AssertionError("Ingestor polled beyond the fixture batches");
            }
            pollTimeouts.add(timeout);
            pollObserver.accept(timeout);
            return batches.get(nextBatch++);
        }

        @Override
        public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
            commits++;
            throw new AssertionError("Worker range ingestion must not acknowledge source offsets");
        }

        @Override
        public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
            seeks = Map.copyOf(offsets);
        }

        @Override
        public Map<TopicPartitionOffset, Long> endOffsets(
                java.util.Collection<TopicPartitionOffset> partitions) {
            Map<TopicPartitionOffset, Long> result = new java.util.HashMap<>();
            for (TopicPartitionOffset partition : partitions) {
                result.put(partition, partition.topic().equals("orders")
                        ? partition.partition() == 0 ? 14L : 22L
                        : 0L);
            }
            return Map.copyOf(result);
        }

        @Override
        public void pauseCompletedPartitions(java.util.Collection<TopicPartitionOffset> partitions) {
            paused.addAll(partitions);
        }

        @Override
        public OptionalLong currentLag() {
            return OptionalLong.empty();
        }

        @Override
        public void close() {
        }
    }
}
