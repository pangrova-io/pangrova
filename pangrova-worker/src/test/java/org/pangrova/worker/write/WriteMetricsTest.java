package org.pangrova.worker.write;

import org.junit.jupiter.api.Test;
import org.pangrova.observability.api.metrics.DoubleHistogram;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.MetricAttributes;
import org.pangrova.observability.api.tracing.Scope;
import org.pangrova.observability.api.tracing.Span;
import org.pangrova.observability.api.tracing.enums.SpanKind;
import org.pangrova.observability.api.tracing.enums.StatusCode;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.worker.write.WriteBatchFixtures.BatchSink;
import org.pangrova.worker.write.WriteBatchFixtures.RowSink;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.worker.write.WriteBatchFixtures.descriptor;
import static org.pangrova.worker.write.WriteBatchFixtures.directRange;
import static org.pangrova.worker.write.WriteBatchFixtures.executor;
import static org.pangrova.worker.write.WriteBatchFixtures.integers;

class WriteMetricsTest {
    private static final String PREFIX = "pangrova.worker.write.";
    private static final String TASK = "write-task";
    private final RecordingMetrics provider = new RecordingMetrics();
    private final RecordingTracing tracing = new RecordingTracing();
    private final WriteMetrics metrics = new WriteMetrics(provider, tracing);

    @Test
    void registersOnlySevenInstrumentsWithObservableWorkerSemantics() {
        assertThat(provider.counters.keySet()).containsExactlyInAnyOrder(
                PREFIX + "rows", PREFIX + "bytes", PREFIX + "sessions.failed",
                PREFIX + "receipts", PREFIX + "receipt.bytes");
        assertThat(provider.histograms.keySet()).containsExactlyInAnyOrder(
                PREFIX + "batch.duration", PREFIX + "commit.duration");
    }

    @Test
    void aggregatesOnlyTheBorrowedIpcRangesAndRetainsTheCommitReceiptOnce() throws IOException {
        byte[] first = integers(List.of("id"), new Integer[] {11}, new Integer[] {12});
        byte[] second = integers(List.of("id"), new Integer[] {13});
        var sink = new BatchSink(batch -> {});
        try (var writer = executor(metrics, sink, "id")) {
            long handle = writer.beginWrite(descriptor("id"));
            writer.appendDirectBatch(handle, directRange(first), 2, 1);
            writer.appendDirectBatch(handle, directRange(second), 1, 1);
            assertThat(sink.batchCalls).isEqualTo(2);
            assertThat(provider.count("rows")).isEqualTo(3);
            assertThat(provider.count("bytes")).isEqualTo(first.length + second.length);
            assertThat(provider.count("receipts")).isZero();
            var result = writer.commitWrite(handle);
            assertThat(result.rowsWritten()).isEqualTo(3);
            assertThat(provider.count("receipts")).isOne();
            assertThat(provider.count("receipt.bytes")).isEqualTo(result.commitMetadata().length);
            writer.publishCommitMetadataForTask(TASK, result.commitMetadata());
            writer.abortWrite(handle);
            assertThat(writer.drainCommitMetadataForTask(TASK)).containsExactly(result.commitMetadata());
            assertThat(provider.count("receipts")).isOne();
            assertThat(provider.count("receipt.bytes")).isEqualTo(result.commitMetadata().length);
            assertThat(provider.count("sessions.failed")).isZero();
            assertOperations("batch", "batch", "commit");
        }
    }

    @Test
    void rejectedAppendDoesNotCountPayloadOrRepeatFailureDuringCleanup() throws IOException {
        byte[] bytes = integers(List.of("id"), new Integer[] {1});
        var failure = new IllegalStateException("cannot append to catalog");
        var sink = new BatchSink(batch -> { throw failure; });
        sink.abortFailure = new IllegalStateException("discard unavailable");
        try (var writer = executor(metrics, sink, "id")) {
            long handle = writer.beginWrite(descriptor("id"));
            assertThatThrownBy(() -> writer.appendDirectBatch(handle, directRange(bytes), 1, 1)).isSameAs(failure);
            assertThat(provider.count("sessions.failed")).isOne();
            assertThat(writer.activeSessionCount()).isOne();
            assertThatThrownBy(() -> writer.releaseTask(TASK)).isSameAs(sink.abortFailure);
            sink.abortFailure = null;
            writer.releaseTask(TASK);
            assertThat(writer.activeSessionCount()).isZero();
            assertThat(provider.count("sessions.failed")).isOne();
            assertThat(provider.count("rows")).isZero();
            assertThat(provider.count("bytes")).isZero();
            assertOperations("batch ERROR");
        }
    }

    @Test
    void failedFinishRecordsCommitLatencyWithoutInventingAReceipt() {
        var failure = new IllegalStateException("cannot commit to catalog");
        var sink = new RowSink(page -> {}) {
            @Override public byte[] finishWithMetadata() {
                throw failure;
            }
        };
        try (var writer = executor(metrics, sink, "id")) {
            long handle = writer.beginWrite(descriptor("id"));
            assertThatThrownBy(() -> writer.commitWrite(handle)).isSameAs(failure);
            writer.abortWrite(handle);
            assertThat(sink.events).containsExactly("abort", "close");
            assertThat(provider.count("sessions.failed")).isOne();
            assertThat(provider.count("receipts")).isZero();
            assertThat(provider.count("receipt.bytes")).isZero();
            assertOperations("commit ERROR");
        }
    }

    @Test
    void retryAfterFailedCloseRetainsOneReceiptAndOneFailedSession() {
        var sink = new RowSink(page -> {});
        sink.closeFailure = new IllegalStateException("close unavailable");
        try (var writer = executor(metrics, sink, "id")) {
            long handle = writer.beginWrite(descriptor("id"));
            assertThatThrownBy(() -> writer.commitWrite(handle)).isSameAs(sink.closeFailure);
            assertThat(provider.count("receipts")).isZero();
            assertThat(provider.count("sessions.failed")).isOne();
            sink.closeFailure = null;
            assertThat(writer.commitWrite(handle).commitMetadata()).containsExactly(1, 2, 3);
            assertThat(sink.events).containsOnlyOnce("finish").doesNotContain("abort");
            assertThat(provider.count("receipts")).isOne();
            assertThat(provider.count("receipt.bytes")).isEqualTo(3);
            assertThat(provider.count("sessions.failed")).isOne();
            assertOperations("commit ERROR", "commit");
        }
    }

    @Test
    void countsEachAbortedSessionOnceAcrossExplicitAbortAndBulkCleanup() {
        var sink = new RowSink(page -> {});
        try (var writer = executor(metrics, sink, "id")) {
            long first = writer.beginWrite(descriptor("id"));
            writer.abortWrite(first);
            writer.abortWrite(first);
            assertThat(provider.count("sessions.failed")).isOne();
            writer.beginWrite(descriptor("id"));
            sink.closeFailure = new IllegalStateException("close unavailable");
            assertThatThrownBy(writer::closeAllSessions).isSameAs(sink.closeFailure);
            assertThat(provider.count("sessions.failed")).isEqualTo(2);
            sink.closeFailure = null;
            writer.closeAllSessions();
            assertThat(provider.count("sessions.failed")).isEqualTo(2);
            assertOperations();
        }
    }

    @Test
    void nativePublicationCountsOnlyFirstNonemptyRetentionPerTask() {
        try (var writer = executor(metrics, new RowSink(page -> {}), "id")) {
            assertThatThrownBy(() -> writer.publishCommitMetadataForTask(TASK, new byte[0]))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(provider.count("receipts")).isZero();
            writer.publishCommitMetadataForTask(TASK, new byte[] {4, 5});
            writer.publishCommitMetadataForTask(TASK, new byte[] {4, 5});
            assertThatThrownBy(() -> writer.publishCommitMetadataForTask(TASK, new byte[] {6}))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("Conflicting");
            writer.publishCommitMetadataForTask("another-task", new byte[] {7});
            assertThat(writer.drainCommitMetadataForTask(TASK)).containsExactly(4, 5);
            assertThat(writer.drainCommitMetadataForTask("another-task")).containsExactly(7);
            assertThat(provider.count("receipts")).isEqualTo(2);
            assertThat(provider.count("receipt.bytes")).isEqualTo(3);
            assertThat(provider.count("sessions.failed")).isZero();
            assertOperations();
        }
    }

    @Test
    void conflictingConnectorFinishPreservesTheFirstNativeReceiptAndFailsTheCommit() {
        var sink = new RowSink(page -> {});
        try (var writer = executor(metrics, sink, "id")) {
            long handle = writer.beginWrite(descriptor("id"));
            writer.publishCommitMetadataForTask(TASK, new byte[] {9});
            assertThatThrownBy(() -> writer.commitWrite(handle))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("Conflicting");
            assertThat(sink.events).containsExactly("finish", "close");
            assertThat(writer.drainCommitMetadataForTask(TASK)).containsExactly(9);
            assertThat(provider.count("receipts")).isOne();
            assertThat(provider.count("receipt.bytes")).isOne();
            assertThat(provider.count("sessions.failed")).isOne();
            assertOperations("commit ERROR");
        }
    }

    @Test
    void emptyRowsStillCarryIpcBytesButEmptyCommitMetadataDoesNotCountAsAReceipt() throws IOException {
        byte[] bytes = integers(List.of("id"));
        var sink = new RowSink(page -> {}) {
            @Override public byte[] finishWithMetadata() {
                return new byte[0];
            }
        };
        try (var writer = executor(metrics, sink, "id")) {
            long handle = writer.beginWrite(descriptor("id"));
            writer.appendDirectBatch(handle, directRange(bytes), 0, 1);
            assertThat(writer.commitWrite(handle).commitMetadata()).isEmpty();
            assertThat(provider.count("rows")).isZero();
            assertThat(provider.count("bytes")).isEqualTo(bytes.length);
            assertThat(provider.count("receipts")).isZero();
            assertThat(provider.count("receipt.bytes")).isZero();
            assertThat(provider.count("sessions.failed")).isZero();
            assertOperations("batch", "commit");
        }
    }

    @Test
    void noOpProvidersPreserveTheWriteResultAndAbort() throws IOException {
        var sink = new RowSink(page -> {});
        var disabled = new WriteMetrics(new NoOpMetricsProvider(), new NoOpTracingProvider());
        try (var writer = executor(disabled, sink, "id")) {
            long handle = writer.beginWrite(descriptor("id"));
            writer.appendDirectBatch(handle, directRange(integers(List.of("id"), new Integer[] {7})), 1, 1);
            assertThat(writer.commitWrite(handle).rowsWritten()).isOne();
            assertThat(writer.drainCommitMetadataForTask(TASK)).containsExactly(1, 2, 3);
            writer.abortWrite(writer.beginWrite(descriptor("id")));
            assertThat(writer.activeSessionCount()).isZero();
        }
    }

    private void assertOperations(String... expected) {
        assertThat(tracing.spans).extracting(RecordedSpan::outcome).containsExactly(expected);
        assertThat(tracing.spans).allSatisfy(span -> {
            assertThat(span.ends).isOne();
            assertThat(span.scopeCloses).isOne();
            assertThat(span.handle).isPositive();
        });
        for (String operation : List.of("batch", "commit")) {
            long attempts = tracing.spans.stream().filter(span -> span.name.equals(PREFIX + operation)).count();
            assertThat(provider.histograms.get(PREFIX + operation + ".duration")).isEqualTo(attempts);
        }
    }

    private static final class RecordingMetrics extends NoOpMetricsProvider {
        private final Map<String, Long> counters = new HashMap<>();
        private final Map<String, Long> histograms = new HashMap<>();

        long count(String name) {
            return counters.get(PREFIX + name);
        }

        @Override
        public LongCounter createCounter(String name, String description, String unit) {
            assertThat(counters.putIfAbsent(name, 0L)).isNull();
            return new LongCounter() {
                @Override public void add(long value) {
                    counters.merge(name, value, Long::sum);
                }

                @Override public void add(long value, MetricAttributes attributes) {
                    assertThat(attributes.asMap()).isEmpty();
                    add(value);
                }
            };
        }

        @Override
        public DoubleHistogram createHistogram(String name, String description, String unit, List<Double> boundaries) {
            assertThat(unit).isEqualTo("s");
            assertThat(histograms.putIfAbsent(name, 0L)).isNull();
            return new DoubleHistogram() {
                @Override public void record(double value) {
                    assertThat(value).isFinite().isNotNegative();
                    histograms.merge(name, 1L, Long::sum);
                }

                @Override public void record(double value, MetricAttributes attributes) {
                    assertThat(attributes.asMap()).isEmpty();
                    record(value);
                }
            };
        }
    }

    private static final class RecordingTracing extends NoOpTracingProvider {
        private final List<RecordedSpan> spans = new ArrayList<>();

        @Override
        public Span startSpan(String name, SpanKind kind) {
            assertThat(kind).isEqualTo(SpanKind.INTERNAL);
            assertThat(name).isIn(PREFIX + "batch", PREFIX + "commit");
            var span = new RecordedSpan(name);
            spans.add(span);
            return span;
        }
    }

    private static final class RecordedSpan implements Span {
        private final String name;
        private StatusCode status = StatusCode.UNSET;
        private int ends;
        private int scopeCloses;
        private long handle;

        RecordedSpan(String name) {
            this.name = name;
        }

        String outcome() {
            return name.substring(PREFIX.length()) + (status == StatusCode.ERROR ? " ERROR" : "");
        }

        @Override public Span setAttribute(String key, String value) {
            assertThat(key).isNotEqualTo("connector.type");
            assertThat(value).doesNotContain("catalog", TASK);
            return this;
        }

        @Override public Span setAttribute(String key, long value) {
            assertThat(key).isEqualTo("write.handle");
            handle = value;
            return this;
        }

        @Override public Span setStatus(StatusCode code, String description) {
            assertThat(ends).isZero();
            if (description != null) assertThat(description).doesNotContain("catalog", TASK);
            status = code;
            return this;
        }

        @Override public Span recordException(Throwable exception) {
            assertThat(exception.getMessage()).doesNotContain("catalog", TASK);
            return this;
        }

        @Override public Scope makeCurrent() {
            return () -> scopeCloses++;
        }

        @Override public void end() {
            assertThat(scopeCloses).isOne();
            ends++;
        }
    }
}
