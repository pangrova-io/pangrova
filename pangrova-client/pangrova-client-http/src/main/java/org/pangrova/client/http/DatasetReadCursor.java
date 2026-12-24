package org.pangrova.client.http;

import org.pangrova.common.client.enums.QueryLifecycleState;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.transport.client.ResultCursor;
import org.pangrova.transport.client.DetachableResultCursor;
import org.pangrova.transport.client.ResultSchemaIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Single-consumer streaming result owned by an actual Dataset admission.
 *
 * <p>Close this cursor before closing its REST client. A materialized page's
 * final row is withheld until clean EOF and the exact live query's FINISHED
 * state are observed. Snapshot reads promise no row count or resume ordinal.</p>
 */
public final class DatasetReadCursor implements ResultCursor {
    /** Observed successful terminal state and actual close acceptance; physical drain is only the observed flag. */
    public record Completion(String readId, long liveVersion, boolean drained) {}

    private final DatasetVersionStatus version;
    private final DatasetRangeRequest range;
    private final String readId;
    private final Instant expires;
    private final QueryObservation observation;
    private final QueryObservation.StatusReader statuses;
    private final Runnable release;
    private final List<ColumnDescriptor> columns;
    private final ResultSchemaIdentity schemaIdentity;
    private ResultCursor source;
    private long position;
    private Object[] finalRow;
    private Completion completion;
    private boolean onRow;
    private boolean closeAttempted;
    private boolean closed;

    DatasetReadCursor(DatasetVersionStatus version, DatasetRangeRequest range, String readId, Instant expires,
            List<String> projection, DetachableResultCursor source, QueryObservation observation,
            QueryObservation.StatusReader statuses, Runnable release) {
        this.version = Objects.requireNonNull(version);
        this.range = range;
        this.readId = Objects.requireNonNull(readId);
        this.expires = Objects.requireNonNull(expires);
        this.source = Objects.requireNonNull(source);
        this.observation = Objects.requireNonNull(observation);
        this.statuses = Objects.requireNonNull(statuses);
        this.release = Objects.requireNonNull(release);
        this.columns = List.copyOf(source.columns());
        this.schemaIdentity = Objects.requireNonNull(source.schemaIdentity());
        if (!columns.stream().map(ColumnDescriptor::name).toList().equals(projection)) {
            throw DatasetReadWire.invalid("Dataset stream schema differs from its exact published projection");
        }
        if (range != null) {
            position = range.start();
        }
        checkActive();
    }

    public DatasetVersionStatus versionStatus() { return version; }

    /** Present only for a materialized immutable page, never for a logical snapshot. */
    public Optional<DatasetRangeRequest> range() { return Optional.ofNullable(range); }

    public String readId() { return readId; }

    public Instant expiresAt() { return expires; }

    @Override
    public List<ColumnDescriptor> columns() { return columns; }

    public ResultSchemaIdentity schemaIdentity() { return schemaIdentity; }

    /** False proves clean EOF, successful live terminal status and accepted close intent. */
    @Override
    public boolean next() {
        requireOpen();
        onRow = false;
        finalRow = null;
        if (completion != null) {
            return false;
        }
        try {
            checkActive();
            if (!source.next()) {
                if (range != null) {
                    throw cardinality("Dataset stream ended before its exact requested range");
                }
                finish();
                return false;
            }
            checkActive();
            if (range != null) {
                advanceRange();
            }
            onRow = true;
            return true;
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, this);
            throw failure;
        }
    }

    private void advanceRange() {
        long end = position + 1;
        if (end == range.stop()) {
            // Flight owns a reusable current batch. Retain only this last detached row before probing EOF.
            Object[] last = new Object[columns.size()];
            for (int column = 0; column < last.length; column++) {
                last[column] = source.value(column);
            }
            if (source.next()) {
                throw cardinality("Dataset stream contains rows beyond its exact requested range");
            }
            finish();
            finalRow = last;
        }
        position = end;
    }

    @Override
    public Object value(int column) {
        requireOpen();
        if (!onRow) {
            throw new IllegalStateException("Dataset cursor is not on a row");
        }
        Objects.checkIndex(column, columns.size());
        try {
            checkActive();
            Object value = finalRow == null ? source.value(column) : finalRow[column];
            checkActive();
            return value;
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, this);
            throw failure;
        }
    }

    /** Present only after actual successful EOF/terminal observation and accepted close intent. */
    public Optional<Completion> completion() { return Optional.ofNullable(completion); }

    /** Observe the actual original physical drain after EOF and accepted close intent. */
    Completion requireDrained() {
        requireOpen();
        if (completion == null) throw new IllegalStateException("Dataset result is not completely consumed");
        checkActive();
        if (!completion.drained()) {
            var status = observation.awaitStatus(statuses, QueryWaitTarget.DRAINED);
            if (status.lifecycleState() != QueryLifecycleState.FINISHED) {
                throw new PangrovaClientException("DATASET_READ_FAILED",
                        "Dataset read drain did not finish successfully");
            }
            checkActive();
            completion = new Completion(readId, status.version(), true);
        }
        return completion;
    }

    private void finish() {
        closeSource();
        checkActive();
        QueryStatusResponse status = observation.awaitStatus(statuses, QueryWaitTarget.TERMINAL);
        if (status.lifecycleState() != QueryLifecycleState.FINISHED) {
            throw new PangrovaClientException("DATASET_READ_FAILED", "Dataset read did not finish successfully");
        }
        checkActive();
        releaseOnce();
        checkActive();
        completion = new Completion(readId, status.version(), Boolean.TRUE.equals(status.drained()));
    }

    private void checkActive() {
        if (!Instant.now().isBefore(expires)) {
            throw DatasetReadWire.expired();
        }
        observation.checkActive();
    }

    private static PangrovaClientException cardinality(String message) {
        return new PangrovaClientException("DATASET_READ_CARDINALITY_MISMATCH", message);
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("Dataset cursor is closed");
        }
    }

    /** Releases Flight resources, then sends exact close intent once; uncertainty is reported, never retried. */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        onRow = false;
        finalRow = null;
        ResourceCloser.closeAll(null, this::closeSource, this::releaseOnce);
    }

    private void closeSource() {
        if (source != null) {
            var owned = source;
            source = null;
            owned.close();
        }
    }

    private void releaseOnce() {
        if (!closeAttempted) {
            closeAttempted = true;
            release.run();
        }
    }
}
