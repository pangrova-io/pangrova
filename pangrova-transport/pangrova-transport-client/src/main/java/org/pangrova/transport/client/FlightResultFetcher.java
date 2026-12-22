/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.transport.client;

import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.transport.client.exception.TransportConnectionException;
import org.pangrova.transport.client.exception.TransportException;
import org.pangrova.transport.client.exception.TransportServerException;

import org.apache.arrow.flight.CallOptions;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.transport.client.security.ResultTransportSecurity;
import org.pangrova.transport.client.ipc.ArrowIpcOutput;
import org.pangrova.transport.client.ipc.ArrowIpcSequenceWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongConsumer;

/**
 * Opens forward-only cursors over Flight result streams.
 *
 * <p>Manages a pool of {@link FlightClient} instances keyed by {@code host:port}.
 * Clients are created on demand and evicted when connection errors are detected.
 * The owning {@link BufferAllocator} is released in {@link #close()}.</p>
 *
 * <h4>Timeout strategy (per-batch idle detection)</h4>
 * <p>Uses the production-standard pattern for server-streaming RPCs: instead of
 * setting a gRPC call-level deadline (which would kill long-running but healthy
 * streams after a fixed wall-clock duration), each individual {@code stream.next()}
 * call is bounded by {@link #BATCH_IDLE_TIMEOUT_SECONDS}. This means large result
 * sets that continuously produce batches never timeout, while stuck tasks that stop
 * producing data are detected within the idle window.</p>
 *
 * <p>Errors are classified and rethrown as {@link TransportConnectionException}
 * (connection failures) or {@link TransportServerException} (server errors), so
 * callers in {@code client-*} modules never import Arrow types.</p>
 */
public final class FlightResultFetcher implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(FlightResultFetcher.class);

    private static final long DEFAULT_ALLOCATOR_LIMIT = 512L * 1024 * 1024;

    /** HTTP-style status surfaced as "service unavailable" when Flight reports RESOURCE_EXHAUSTED. */
    private static final int HTTP_STATUS_UNAVAILABLE = 503;
    /** HTTP-style status surfaced as "unauthenticated" when Flight reports UNAUTHENTICATED. */
    private static final int HTTP_STATUS_UNAUTHORIZED = 401;
    /** HTTP-style status surfaced as "forbidden" when Flight reports UNAUTHORIZED. */
    private static final int HTTP_STATUS_FORBIDDEN = 403;

    /**
     * Per-batch idle timeout for server-streaming DoGet RPCs.
     * If {@code stream.next()} does not return within this window, the task is
     * considered stuck and a {@link TransportConnectionException} is raised.
     * This is NOT a call-level deadline — streams that continuously produce
     * batches run indefinitely without hitting this limit.
     */
    public static final long BATCH_IDLE_TIMEOUT_SECONDS = 120;

    /**
     * Daemon-thread executor for async {@code stream.next()} calls.
     * Submitting the blocking gRPC read to a dedicated thread allows the
     * calling thread to enforce idle timeout via {@link Future#get(long, TimeUnit)}.
     */
    private final ExecutorService batchReadExecutor =
            Executors.newCachedThreadPool(r -> {
                Thread t = new Thread(r, "flight-batch-reader");
                t.setDaemon(true);
                return t;
            });

    private final BufferAllocator allocator;
    private final int maxFlightMessageBytes;
    private final ResultTransportSecurity security;
    private final ResultTransportLifecycle lifecycle = new ResultTransportLifecycle();

    public FlightResultFetcher() {
        this(ResultTransportSecurity.systemTrust(false));
    }

    /**
     * Creates a result fetcher with a policy independent of REST trust stores.
     *
     * @param security immutable result TLS policy and optional PEM material
     */
    public FlightResultFetcher(ResultTransportSecurity security) {
        this(security, DEFAULT_ALLOCATOR_LIMIT);
    }

    /**
     * Constructor with a configurable Arrow allocator upper bound. The limit is a
     * hard cap on Arrow-managed decoded result buffers (defaults to 512 MiB).
     * It is not a total client-process or transport RSS cap. A
     * non-positive value is rejected so the cap can never be silently disabled.
     *
     * @param security immutable result TLS policy and optional PEM material
     * @param allocatorLimitBytes positive hard bound for result buffering
     */
    public FlightResultFetcher(ResultTransportSecurity security, long allocatorLimitBytes) {
        this(security, allocatorLimitBytes, ResultFlightLimits.defaultMessageBytes(allocatorLimitBytes));
    }

    /**
     * Opens result streams with separate decoded-buffer and incoming FlightData message bounds.
     * Neither bound alone represents total process RSS. The message cap can be tightened
     * below the canonical transport ceiling for deployments with smaller individual batches.
     */
    public FlightResultFetcher(ResultTransportSecurity security, long allocatorLimitBytes, int maxFlightMessageBytes) {
        this.maxFlightMessageBytes = ResultFlightLimits.checkedMessageBytes(allocatorLimitBytes, maxFlightMessageBytes);
        this.security = Objects.requireNonNull(security, "security");
        this.allocator = new RootAllocator(allocatorLimitBytes);
    }

    int maxFlightMessageBytes() {
        return maxFlightMessageBytes;
    }

    /** The Arrow allocator's hard upper bound in bytes (package-private for tests). */
    long allocatorLimitBytes() {
        return allocator.getLimit();
    }

    long peakAllocatedBytes() {
        return allocator.getPeakMemoryAllocation();
    }

    /**
     * Opens the stream and reads through the first data batch or EOF under the caller's deadline.
     * The cursor can either be closed destructively or detached for a later {@link #reopen}.
     */
    public DetachableResultCursor open(ResultEndpoint endpoint, long deadlineEpochMs) {
        return openCursor(endpoint, deadlineEpochMs, true, null);
    }

    /** Resumes a detached attempt from its retained registration. */
    public DetachableResultCursor reopen(DetachedResult detached) {
        Objects.requireNonNull(detached, "detached");
        return openCursor(detached.endpoint(), detached.deadlineEpochMs(), true, detached.token());
    }

    /**
     * Writes the native Flight stream as Arrow IPC without decoding Java rows.
     * The caller owns the channel; this method closes only the owned result stream.
     */
    public long exportArrowIpc(ResultEndpoint endpoint, long deadlineEpochMs, WritableByteChannel output)
            throws IOException {
        return exportArrowIpc(endpoint, deadlineEpochMs, output, null);
    }

    /**
     * Streams the exact declared projection without Java row decoding. The expected row count,
     * if supplied, is exact; otherwise the return value is only the observed count.
     * The caller owns the draft output; only a successful return confirms complete transport.
     */
    public long exportArrowIpc(ResultEndpoint endpoint, long deadlineEpochMs, WritableByteChannel output,
            List<String> expectedColumns, OptionalLong expectedRows) throws IOException {
        return exportArrowIpc(endpoint, deadlineEpochMs, output, new IpcExpectation(expectedColumns, expectedRows));
    }

    /**
     * Streams only application columns after checking the ordered leading BIGINT locator.
     * The callback validates every position before the corresponding batch can enter the draft.
     */
    public long exportOrderedArrowIpc(ResultEndpoint endpoint, long deadlineEpochMs, WritableByteChannel output,
            List<String> wireColumns, LongConsumer positions) throws IOException {
        Objects.requireNonNull(positions, "Original position validator");
        Objects.requireNonNull(output, "Arrow IPC output");
        if (!output.isOpen()) throw new IOException("Arrow IPC output is closed");
        var expectation = new IpcExpectation(wireColumns, OptionalLong.empty());
        try (var cursor = openCursor(endpoint, deadlineEpochMs, false, null)) {
            return cursor.exportOrderedArrowIpc(output, expectation, positions);
        }
    }

    /** One caller-owned draft across independently opened, sequential exact result pages. */
    public interface IpcSequence extends AutoCloseable {
        long append(ResultEndpoint endpoint, long deadlineEpochMs, long exactRows) throws IOException;
        /** Append a full admitted stage whose observed cardinality can be zero or unknown before Flight. */
        long appendStage(ResultEndpoint endpoint, long deadlineEpochMs) throws IOException;
        void finish() throws IOException;
        @Override void close();
    }

    /**
     * Retains one Arrow writer and schema, but never retains a completed Flight stream.
     * The destination remains caller-owned and is publishable only after the complete result succeeds.
     */
    public IpcSequence openArrowIpcSequence(WritableByteChannel output, List<String> expectedColumns)
            throws IOException {
        Objects.requireNonNull(output, "Arrow IPC output");
        if (!output.isOpen()) throw new IOException("Arrow IPC output is closed");
        var expectation = new IpcExpectation(expectedColumns, OptionalLong.empty());
        var operation = lifecycle.enter();
        ArrowIpcSequenceWriter writer = null;
        try {
            writer = new ArrowIpcSequenceWriter(allocator, output);
            return new OwnedIpcSequence(operation, writer, expectation.columns());
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, ResourceCloser.present(writer, ArrowIpcSequenceWriter::close),
                    operation::close);
            throw failure;
        }
    }

    private final class OwnedIpcSequence implements IpcSequence {
        private final ResultTransportLifecycle.Operation operation;
        private final ArrowIpcSequenceWriter writer;
        private final List<String> columns;
        private boolean failed;
        private boolean finished;
        private boolean closed;

        private OwnedIpcSequence(ResultTransportLifecycle.Operation operation,
                ArrowIpcSequenceWriter writer, List<String> columns) {
            this.operation = operation;
            this.writer = writer;
            this.columns = columns;
        }

        @Override
        public long append(ResultEndpoint endpoint, long deadlineEpochMs, long exactRows) throws IOException {
            requireWritable();
            if (exactRows <= 0) {
                throw new IllegalArgumentException("Arrow IPC sequence page must be nonempty");
            }
            return transfer(endpoint, deadlineEpochMs, OptionalLong.of(exactRows));
        }

        @Override
        public long appendStage(ResultEndpoint endpoint, long deadlineEpochMs) throws IOException {
            requireWritable();
            return transfer(endpoint, deadlineEpochMs, OptionalLong.empty());
        }

        private long transfer(ResultEndpoint endpoint, long deadlineEpochMs, OptionalLong expected) throws IOException {
            try (var cursor = openCursor(endpoint, deadlineEpochMs, false, null)) {
                var expectation = new IpcExpectation(columns, expected);
                long rows = cursor.writeArrowBatches(expectation, writer::write);
                if (rows == 0) {
                    // A schema-only stage must still participate in schema agreement, including an empty first stage.
                    writer.acceptSchema(cursor.root, cursor.stream.getDictionaryProvider());
                    cursor.requireDeadline();
                }
                return rows;
            } catch (IOException | RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        @Override
        public void finish() throws IOException {
            requireWritable();
            try {
                writer.finish();
                finished = true;
            } catch (IOException | RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        private void requireWritable() {
            if (closed || finished || failed) {
                throw new IllegalStateException("Arrow IPC sequence is no longer writable");
            }
        }

        @Override
        public void close() {
            if (closed) return;
            closed = true;
            ResourceCloser.closeAll(null, writer::close, operation::close);
        }
    }

    @FunctionalInterface
    private interface IpcBatchWriter {
        void write(VectorSchemaRoot root, DictionaryProvider dictionaries) throws IOException;
    }

    private record IpcExpectation(List<String> columns, OptionalLong rows) {
        private IpcExpectation {
            columns = List.copyOf(columns);
            Objects.requireNonNull(rows, "Arrow IPC expected row count");
            if (columns.isEmpty() || (rows.isPresent() && rows.getAsLong() < 0)) {
                throw new IllegalArgumentException("Arrow IPC expected projection or row count is invalid");
            }
        }
    }

    private long exportArrowIpc(ResultEndpoint endpoint, long deadlineEpochMs, WritableByteChannel output,
            IpcExpectation expectation) throws IOException {
        Objects.requireNonNull(output, "Arrow IPC output");
        if (!output.isOpen()) throw new IOException("Arrow IPC output is closed");
        try (var cursor = openCursor(endpoint, deadlineEpochMs, false, null)) {
            return cursor.exportArrowIpc(output, expectation);
        }
    }

    private FlightCursor openCursor(ResultEndpoint endpoint, long deadlineEpochMs,
            boolean readColumnDescriptors, String resumeToken) {
        Objects.requireNonNull(endpoint, "endpoint");
        var operation = lifecycle.enter();
        ResultTransportLifecycle.ClientLease lease = null;
        ResultTransportLifecycle.StreamOwner stream = null;
        try {
            Location location = resolveLocation(endpoint);
            lease = lifecycle.client(poolKey(endpoint), () -> buildClient(location));
            stream = lifecycle.stream(lease, openStream(lease.client(), endpoint, deadlineEpochMs, resumeToken),
                    batchReadExecutor);
            var cursor = new FlightCursor(endpoint, deadlineEpochMs, operation, lease, stream);
            cursor.prime(readColumnDescriptors);
            return cursor;
        } catch (RuntimeException failure) {
            TransportException error = readError(endpoint, deadlineEpochMs, failure, lease);
            closeAfterFailure(stream, error);
            closeAfterFailure(lease, error);
            operation.close();
            throw error;
        } catch (Error failure) {
            closeAfterFailure(stream, failure);
            closeAfterFailure(lease, failure);
            operation.close();
            throw failure;
        }
    }

    private static void closeAfterFailure(AutoCloseable resource, Throwable failure) {
        if (resource == null) return;
        try {
            resource.close();
        } catch (Exception cleanup) {
            failure.addSuppressed(cleanup);
        }
    }

    private static TransportException readError(ResultEndpoint endpoint, long deadlineEpochMs,
            RuntimeException failure, ResultTransportLifecycle.ClientLease lease) {
        TransportException error;
        if (failure instanceof TransportException transport) {
            error = transport;
        } else if (deadlineEpochMs != Long.MAX_VALUE
                && (System.currentTimeMillis() >= deadlineEpochMs
                        || extractFlightStatusCode(failure) == FlightStatusCode.TIMED_OUT)) {
            error = queryDeadlineExceeded(endpoint, failure);
        } else {
            error = classifyError(endpoint, failure);
        }
        if (lease != null && error instanceof TransportConnectionException) {
            lease.retire();
        }
        return error;
    }

    private static FlightStream openStream(
            FlightClient client, ResultEndpoint endpoint, long deadlineEpochMs, String resumeToken) {
        var requested = resumeToken == null ? ticket(endpoint)
                : new Ticket(resumeToken.getBytes(StandardCharsets.UTF_8));
        if (deadlineEpochMs == Long.MAX_VALUE) {
            return client.getStream(requested);
        }
        long remainingMs = deadlineEpochMs - System.currentTimeMillis();
        if (remainingMs <= 0) {
            throw queryDeadlineExceeded(endpoint, null);
        }
        return client.getStream(requested, CallOptions.timeout(remainingMs, TimeUnit.MILLISECONDS));
    }

    private final class FlightCursor implements DetachableResultCursor {
        private final ResultEndpoint endpoint;
        private final long deadlineEpochMs;
        private final ResultTransportLifecycle.Operation operation;
        private final ResultTransportLifecycle.ClientLease lease;
        private final ResultTransportLifecycle.StreamOwner owner;
        private final FlightStream stream;
        private VectorSchemaRoot root;
        private List<ColumnDescriptor> columns;
        private ResultSchemaIdentity schemaIdentity;
        private TransportException readFailure;
        private int row = -1;
        private boolean exhausted;
        private boolean closed;
        private boolean detached;
        private long batchesLoaded;
        private long rowsSurfaced;

        private static final org.slf4j.Logger RESULT_LOG =
                org.slf4j.LoggerFactory.getLogger(FlightResultFetcher.class);

        FlightCursor(ResultEndpoint endpoint, long deadlineEpochMs,
                ResultTransportLifecycle.Operation operation, ResultTransportLifecycle.ClientLease lease,
                ResultTransportLifecycle.StreamOwner owner) {
            this.endpoint = endpoint;
            this.deadlineEpochMs = deadlineEpochMs;
            this.operation = operation;
            this.lease = lease;
            this.owner = owner;
            this.stream = owner.stream();
        }

        void prime(boolean readColumnDescriptors) {
            loadBatch();
            if (root == null) {
                throw serverError("TRANSPORT_RESULT_SCHEMA_MISSING", "Flight DoGet ended without a schema at "
                        + detail(endpoint), -1, null);
            }
            if (readColumnDescriptors) {
                schemaIdentity = ResultSchemaIdentity.capture(root.getSchema(), stream.getDictionaryProvider());
                columns = ArrowBatchDecoder.buildColumns(schemaIdentity.logical());
            }
        }

        /** The Flight root and dictionaries remain owned by this live stream. */
        long exportArrowIpc(WritableByteChannel output, IpcExpectation expected) throws IOException {
            requireIpcProjection(expected);
            long rows;
            try (var writer = new ArrowStreamWriter(root, stream.getDictionaryProvider(),
                    ArrowIpcOutput.borrow(output))) {
                writer.start();
                rows = writeArrowBatches(expected, (batch, dictionaries) -> writer.writeBatch());
                writer.end();
            }
            requireDeadline();
            return rows;
        }

        long exportOrderedArrowIpc(WritableByteChannel output, IpcExpectation expected,
                LongConsumer positions) throws IOException {
            requireIpcProjection(expected);
            var leading = root.getSchema().getFields().get(0);
            if (leading.isNullable() || leading.getDictionary() != null
                    || !(root.getVector(0) instanceof BigIntVector locators)) {
                throw serverError("TRANSPORT_RESULT_SCHEMA_MISMATCH",
                        "Ordered IPC requires a leading non-null BIGINT locator", -1, null);
            }
            org.apache.arrow.vector.types.pojo.Schema schema;
            try {
                schema = ResultSchemaIdentity.projectOrderedSchema(root.getSchema(), expected.columns().get(0));
            } catch (IllegalArgumentException invalid) {
                throw serverError("TRANSPORT_RESULT_SCHEMA_MISMATCH", invalid.getMessage(), -1, invalid);
            }
            // Views borrow Flight's vectors. Never change their value counts or close them.
            // The sequence owns its writable root and releases each batch before the next Flight read.
            var vectors = root.getFieldVectors();
            var projectedVectors = vectors.subList(1, vectors.size());
            long rows;
            try (var writer = new ArrowIpcSequenceWriter(allocator, output)) {
                if (exhausted) {
                    writer.acceptSchema(new VectorSchemaRoot(schema, projectedVectors, 0),
                            stream.getDictionaryProvider());
                }
                rows = writeArrowBatches(expected, (batch, dictionaries) -> {
                    for (int position = 0; position < batch.getRowCount(); position++) {
                        if (locators.isNull(position)) throw cardinality();
                        positions.accept(locators.get(position));
                    }
                    writer.write(new VectorSchemaRoot(schema, projectedVectors, batch.getRowCount()), dictionaries);
                });
                writer.finish();
            }
            requireDeadline();
            return rows;
        }

        private void requireIpcProjection(IpcExpectation expected) {
            requireDeadline();
            if (expected != null && !root.getSchema().getFields().stream()
                    .map(org.apache.arrow.vector.types.pojo.Field::getName).toList().equals(expected.columns())) {
                throw serverError("TRANSPORT_RESULT_SCHEMA_MISMATCH",
                        "Arrow IPC result differs from the declared projection", -1, null);
            }
        }

        long writeArrowBatches(IpcExpectation expected, IpcBatchWriter writer) throws IOException {
            requireIpcProjection(expected);
            long rows = 0;
            while (!exhausted) {
                requireDeadline();
                rows = Math.addExact(rows, root.getRowCount());
                if (expected != null && expected.rows().isPresent() && rows > expected.rows().getAsLong()) {
                    throw cardinality();
                }
                writer.write(root, stream.getDictionaryProvider());
                try {
                    loadBatch();
                } catch (RuntimeException failure) {
                    readFailure = readError(endpoint, deadlineEpochMs, failure, lease);
                    throw readFailure;
                }
            }
            requireDeadline();
            if (expected != null && expected.rows().isPresent() && rows != expected.rows().getAsLong()) {
                throw cardinality();
            }
            return rows;
        }

        private static TransportServerException cardinality() {
            return serverError("TRANSPORT_RESULT_CARDINALITY_MISMATCH",
                    "Arrow IPC result differs from the declared row count", -1, null);
        }

        private void requireDeadline() {
            if (deadlineEpochMs != Long.MAX_VALUE && System.currentTimeMillis() >= deadlineEpochMs) {
                throw queryDeadlineExceeded(endpoint, null);
            }
        }

        @Override
        public List<ColumnDescriptor> columns() {
            return columns;
        }

        @Override
        public ResultSchemaIdentity schemaIdentity() {
            return schemaIdentity;
        }

        @Override
        public boolean next() {
            if (closed) throw new IllegalStateException("Result cursor is closed");
            if (readFailure != null) throw readFailure;
            if (exhausted) return false;
            try {
                requireDeadline();
                if (++row >= root.getRowCount()) {
                    loadBatch();
                    row = 0;
                }
                if (!exhausted) {
                    rowsSurfaced++;
                }
                return !exhausted;
            } catch (RuntimeException failure) {
                readFailure = readError(endpoint, deadlineEpochMs, failure, lease);
                throw readFailure;
            }
        }

        private void loadBatch() {
            while (awaitNextBatch(stream, endpoint, deadlineEpochMs)) {
                if (root == null && stream.hasRoot()) root = stream.getRoot();
                if (root != null && root.getRowCount() > 0) {
                    batchesLoaded++;
                    return;
                }
            }
            if (root == null && stream.hasRoot()) {
                root = stream.getRoot();
                batchesLoaded++;
            }
            exhausted = true;
        }

        @Override
        public Object value(int column) {
            if (closed || exhausted || row < 0) throw new IllegalStateException("Result cursor has no current row");
            if (readFailure != null) throw readFailure;
            try {
                return ArrowBatchDecoder.extractValue(root.getVector(column), row, columns.get(column),
                        stream.getDictionaryProvider());
            } catch (TransportException failure) {
                readFailure = failure;
                throw failure;
            }
        }

        @Override
        public DetachedResult detach() {
            if (closed) throw new IllegalStateException("Result cursor is closed");
            var token = requestDetachToken();
            var handle = new DetachedResult(endpoint, token, deadlineEpochMs);
            detached = true;
            close();
            return handle;
        }

        private String requestDetachToken() {
            try {
                var action = new org.apache.arrow.flight.Action("pangrova.result.detach",
                        endpoint.ticket().getBytes(StandardCharsets.UTF_8));
                var results = lease.client().doAction(action);
                if (!results.hasNext()) {
                    throw serverError("TRANSPORT_RESULT_DETACH_MISSING",
                            "Result detach returned no resume authority at " + detail(endpoint), -1, null);
                }
                return new String(results.next().getBody(), StandardCharsets.UTF_8);
            } catch (RuntimeException failure) {
                throw readError(endpoint, deadlineEpochMs, failure, lease);
            }
        }

        @Override
        public void close() {
            if (closed) return;
            closed = true;
            if (detached) {
                RESULT_LOG.info("event=result_cursor_detached endpoint={} batchesLoaded={} rowsSurfaced={}",
                        detail(endpoint), batchesLoaded, rowsSurfaced);
            } else if (!exhausted && RESULT_LOG.isDebugEnabled()) {
                RESULT_LOG.debug("event=result_cursor_closed_early endpoint={} batchesLoaded={} rowsSurfaced={}",
                        detail(endpoint), batchesLoaded, rowsSurfaced);
            }
            try (operation; lease; owner) {
                root = null;
            }
        }
    }

    /**
     * Awaits the next batch from a Flight stream with per-batch idle timeout.
     *
     * <p>Production-standard pattern for server-streaming RPCs: each individual
     * {@code stream.next()} is bounded by {@link #BATCH_IDLE_TIMEOUT_SECONDS}.
     * If data flows continuously, the stream runs indefinitely; if the server
     * stops producing data, we detect it within the idle window and raise a
     * {@link TransportConnectionException} so callers can retry on a different worker.</p>
     *
     * @param stream   the Arrow Flight stream
     * @param endpoint the endpoint (for error context)
     * @return true if a batch is available, false if stream exhausted
     * @throws TransportConnectionException if idle timeout exceeded
     */
    private boolean awaitNextBatch(
            FlightStream stream, ResultEndpoint endpoint, long deadlineEpochMs) {
        long waitNanos = readWaitNanos(deadlineEpochMs);
        if (waitNanos <= 0) {
            throw queryDeadlineExceeded(endpoint, null);
        }
        Future<Boolean> future = lifecycle.read(batchReadExecutor, stream);
        try {
            return future.get(waitNanos, TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            stream.cancel("Result read deadline or idle timeout", e);
            future.cancel(false); // RPC cancellation wakes the SDK; its real reader retains ownership until exit.
            if (deadlineEpochMs != Long.MAX_VALUE
                    && System.currentTimeMillis() >= deadlineEpochMs) {
                throw queryDeadlineExceeded(endpoint, e);
            }
            throw new TransportConnectionException("TRANSPORT_IDLE_TIMEOUT",
                    "Flight DoGet idle timeout: no batch received within "
                    + BATCH_IDLE_TIMEOUT_SECONDS + "s from " + detail(endpoint)
                    + " — server task is likely stuck", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new RuntimeException(cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted waiting for Flight batch from "
                    + detail(endpoint), e);
        }
    }

    static long readWaitNanos(long deadlineEpochMs) {
        long idleNanos = TimeUnit.SECONDS.toNanos(BATCH_IDLE_TIMEOUT_SECONDS);
        if (deadlineEpochMs == Long.MAX_VALUE) {
            return idleNanos;
        }
        long remainingMs = deadlineEpochMs - System.currentTimeMillis();
        if (remainingMs <= 0) {
            return 0;
        }
        return Math.min(idleNanos, TimeUnit.MILLISECONDS.toNanos(remainingMs));
    }

    private static TransportConnectionException queryDeadlineExceeded(
            ResultEndpoint endpoint, Throwable cause) {
        return new TransportConnectionException(
                "TRANSPORT_QUERY_DEADLINE_EXCEEDED",
                "Flight DoGet query deadline exceeded for " + detail(endpoint), cause);
    }

    static TransportException classifyError(ResultEndpoint endpoint, Exception e) {
        String msg = e.getMessage();
        LOG.warn("event=transport_error endpoint={}:{} errorClass={} errorMessage={}",
                endpoint.host(), endpoint.port(),
                e.getClass().getName(), msg, e);
        String detail = detail(endpoint) + " cause=" + e.getClass().getSimpleName() + ": " + msg;

        FlightStatusCode statusCode = extractFlightStatusCode(e);
        if (statusCode != null) {
            return classifyByFlightStatus(statusCode, detail, e);
        }
        if (e instanceof ConnectException
                || e instanceof SocketTimeoutException
                || e instanceof UnknownHostException
                || e instanceof NoRouteToHostException) {
            return connectionError("TRANSPORT_CONNECTION_FAILED",
                    "Transport connection failed to " + detail, e);
        }
        if (e instanceof IOException && !(e instanceof EOFException)) {
            return connectionError("TRANSPORT_CONNECTION_FAILED",
                    "Transport connection failed to " + detail, e);
        }
        return serverError("TRANSPORT_ERROR", "Failed to fetch result from " + detail, -1, e);
    }

    private static TransportException classifyByFlightStatus(
            FlightStatusCode code, String detail, Exception cause) {
        return switch (code) {
            case UNAVAILABLE -> connectionError("TRANSPORT_UNAVAILABLE",
                    "Transport unavailable: " + detail, cause);
            case TIMED_OUT -> connectionError("TRANSPORT_TIMED_OUT",
                    "Transport timed out: " + detail, cause);
            case NOT_FOUND -> connectionError("TRANSPORT_NOT_FOUND",
                    "Transport endpoint not found: " + detail, cause);
            case RESOURCE_EXHAUSTED -> serverError("TRANSPORT_RESOURCE_EXHAUSTED",
                    "Transport resource exhausted: " + detail, HTTP_STATUS_UNAVAILABLE, cause);
            case UNAUTHENTICATED -> serverError("TRANSPORT_UNAUTHENTICATED",
                    "Transport unauthenticated: " + detail, HTTP_STATUS_UNAUTHORIZED, cause);
            case UNAUTHORIZED -> serverError("TRANSPORT_UNAUTHORIZED",
                    "Transport unauthorized: " + detail, HTTP_STATUS_FORBIDDEN, cause);
            case CANCELLED -> serverError("TRANSPORT_CANCELLED",
                    "Transport cancelled: " + detail, -1, cause);
            default -> serverError("TRANSPORT_ERROR",
                    "Transport error " + code.name() + ": " + detail, -1, cause);
        };
    }

    static FlightStatusCode extractFlightStatusCode(Exception e) {
        Throwable current = e;
        for (int depth = 0; depth < 5 && current != null; depth++) {
            if (current instanceof FlightRuntimeException fre) {
                return fre.status().code();
            }
            current = current.getCause();
        }
        return null;
    }

    /**
     * Builds a FlightClient for the given location.
     *
     * <p>The official SDK channel builder and client share one owned channel;
     * termination is verified before releasing client allocation owners.</p>
     */
    private ResultTransportClientOwner buildClient(Location location) {
        return ResultTransportClientProvider.open(allocator, location, security, maxFlightMessageBytes,
                lifecycle::registerClient);
    }

    private Location resolveLocation(ResultEndpoint endpoint) {
        ResultProtocol protocol = ResultProtocol.fromValue(endpoint.protocol());
        if (security.requireTls() && !protocol.requiresTls()) {
            throw connectionError("TRANSPORT_TLS_REQUIRED",
                    "TLS is required but the result endpoint advertises plaintext transport", null);
        }
        if (protocol.requiresTls()) {
            return Location.forGrpcTls(endpoint.host(), endpoint.port());
        }
        return Location.forGrpcInsecure(endpoint.host(), endpoint.port());
    }

    /** Seals admission; releases owners after actual streams and readers exit; failures retain owners for retry. */
    @Override
    public void close() {
        if (!lifecycle.beginClose()) return;
        boolean completed = false;
        try {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Interrupted before result cleanup");
            }
            lifecycle.closeStreams();
            lifecycle.closeClients();
            batchReadExecutor.shutdown();
            if (!batchReadExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                throw connectionError("TRANSPORT_LIFECYCLE_FAILED",
                        "Result read executor has not exited; retry close", null);
            }
            allocator.close();
            completed = true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw connectionError("TRANSPORT_LIFECYCLE_FAILED",
                    "Result close was interrupted; retry close", interrupted);
        } finally {
            lifecycle.endClose(completed);
        }
    }

    static String poolKey(ResultEndpoint endpoint) {
        return endpoint.protocol() + "://" + endpoint.host() + ":" + endpoint.port();
    }

    private static String detail(ResultEndpoint endpoint) {
        return endpoint.host() + ":" + endpoint.port();
    }

    private static Ticket ticket(ResultEndpoint endpoint) {
        return new Ticket(endpoint.ticket().getBytes(StandardCharsets.UTF_8));
    }

    private static TransportConnectionException connectionError(
            String code, String message, Throwable cause) {
        return new TransportConnectionException(code, message, cause);
    }

    private static TransportServerException serverError(
            String code, String message, int status, Throwable cause) {
        return new TransportServerException(code, message, status, cause);
    }
}
