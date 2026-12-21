package org.pangrova.worker.write;

import org.pangrova.observability.api.metrics.DoubleHistogram;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.pangrova.observability.api.tracing.enums.SpanKind;
import org.pangrova.observability.api.tracing.enums.StatusCode;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;

import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/** Worker-local connector calls and retained Native receipts. No catalog publication is inferred. */
public final class WriteMetrics {
    private static final double NANOS_PER_SECOND = 1_000_000_000.0;
    private static final String BATCH = "pangrova.worker.write.batch";
    private static final String COMMIT = "pangrova.worker.write.commit";

    private static final List<Double> BATCH_SECONDS =
            List.of(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0);
    private static final List<Double> COMMIT_SECONDS =
            List.of(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0);

    private final DoubleHistogram batchDuration;
    private final DoubleHistogram commitDuration;
    private final LongCounter rows;
    private final LongCounter bytes;
    private final LongCounter sessionsFailed;
    private final LongCounter receipts;
    private final LongCounter receiptBytes;
    private final TracingProvider tracing;

    /** Bind all instruments to the same Worker lifetime as the writer. */
    public WriteMetrics(MetricsProvider metrics, TracingProvider tracing) {
        this.tracing = Objects.requireNonNull(tracing, "tracing");
        batchDuration = metrics.createHistogram(BATCH + ".duration", "Connector batch append duration", "s",
                BATCH_SECONDS);
        commitDuration = metrics.createHistogram(COMMIT + ".duration", "Connector finish and receipt retention", "s",
                COMMIT_SECONDS);
        rows = metrics.createCounter("pangrova.worker.write.rows", "Rows in accepted IPC batches", "{row}");
        bytes = metrics.createCounter("pangrova.worker.write.bytes", "Bytes in accepted IPC batches", "By");
        sessionsFailed = metrics.createCounter("pangrova.worker.write.sessions.failed",
                "Writer sessions entering abort after failure or cancellation", "{session}");
        receipts = metrics.createCounter("pangrova.worker.write.receipts",
                "Nonempty task commit receipts retained by the Worker", "{receipt}");
        receiptBytes = metrics.createCounter("pangrova.worker.write.receipt.bytes",
                "Bytes in newly retained task commit receipts", "By");
    }

    /** For embedded executors without a Worker telemetry pipeline. */
    public static WriteMetrics disabled() {
        return new WriteMetrics(new NoOpMetricsProvider(), new NoOpTracingProvider());
    }

    void append(long handle, int rowCount, int byteCount, Runnable operation) {
        measure(BATCH, handle, batchDuration, () -> {
            operation.run();
            rows.add(rowCount);
            bytes.add(byteCount);
            return null;
        });
    }

    WriteCommitResult commit(long handle, Supplier<WriteCommitResult> operation) {
        return measure(COMMIT, handle, commitDuration, operation);
    }

    private <T> T measure(String name, long handle, DoubleHistogram duration, Supplier<T> operation) {
        var span = tracing.startSpan(name, SpanKind.INTERNAL);
        long start = System.nanoTime();
        try (var scope = span.makeCurrent()) {
            span.setAttribute("write.handle", handle);
            return operation.get();
        } catch (RuntimeException | Error failure) {
            span.setStatus(StatusCode.ERROR, failure.getClass().getSimpleName());
            throw failure;
        } finally {
            try {
                duration.record((System.nanoTime() - start) / NANOS_PER_SECOND);
            } finally {
                span.end();
            }
        }
    }

    void failedSession() {
        sessionsFailed.add(1);
    }

    void retainedReceipt(int size) {
        receipts.add(1);
        receiptBytes.add(size);
    }
}
