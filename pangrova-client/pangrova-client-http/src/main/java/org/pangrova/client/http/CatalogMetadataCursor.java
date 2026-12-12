package org.pangrova.client.http;

import org.pangrova.common.client.enums.QueryLifecycleState;
import org.pangrova.common.client.enums.CancelOutcome;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.transport.client.ResultCursor;

import java.util.List;
import java.util.Optional;

/** Single-consumer bounded native metadata rows owned by one actual query and Flight result. */
public final class CatalogMetadataCursor<T> implements AutoCloseable {
    private final QueryExecution query;
    private final QueryObservation observation;
    private final CatalogMetadataPlan<T> plan;
    private final List<ColumnDescriptor> columns;
    private ResultCursor source;
    private T current;
    private QueryStatusResponse completion;
    private boolean closed;
    private boolean terminalObserved;
    private boolean cancelAttempted;
    private CancelOutcome cancellation;

    CatalogMetadataCursor(QueryExecution query, QueryObservation observation, ResultCursor source,
            CatalogMetadataPlan<T> plan, List<ColumnDescriptor> columns) {
        this.query = query;
        this.observation = observation;
        this.source = source;
        this.plan = plan;
        this.columns = List.copyOf(columns);
    }

    /** Actual stream schema, available even for an empty listing and after close. */
    public List<ColumnDescriptor> columns() {
        return columns;
    }

    /** Advances one accepted row; false requires actual successful terminal evidence after Flight EOF. */
    public boolean next() {
        if (closed) throw new IllegalStateException("Catalog metadata cursor is closed");
        current = null;
        if (completion != null) return false;
        try {
            observation.checkActive();
            while (source.next()) {
                var row = plan.decoder().apply(source, columns);
                if (plan.filter().test(row)) {
                    current = row;
                    return true;
                }
                observation.checkActive();
            }
            closeSource();
            var terminal = observation.await(query, QueryWaitTarget.TERMINAL);
            terminalObserved = true;
            requireFinished(terminal);
            completion = terminal;
            return false;
        } catch (RuntimeException | Error failure) {
            closePreserving(failure);
            throw failure;
        }
    }

    /** Returns one detached typed row. No complete result set is buffered by this facade. */
    public T row() {
        if (current == null || closed) throw new IllegalStateException("Catalog metadata cursor is not on a row");
        return current;
    }

    /** Present only after consuming EOF and confirming FINISHED, not an inferred drain receipt. */
    public Optional<QueryStatusResponse> completion() {
        return Optional.ofNullable(completion);
    }

    /** Waits for actual physical drain after successful result consumption, within the original budget. */
    public QueryStatusResponse awaitDrained() {
        if (completion == null || closed) throw new IllegalStateException("Catalog result is not completely consumed");
        if (!Boolean.TRUE.equals(completion.drained())) {
            var drained = observation.await(query, QueryWaitTarget.DRAINED);
            requireFinished(drained);
            completion = drained;
        }
        return completion;
    }

    /** Requests cancellation once. An uncertain cancellation is never silently repeated. */
    public CancelOutcome cancel() {
        if (cancelAttempted) {
            if (cancellation == null) {
                throw new IllegalStateException("Catalog query cancellation outcome is unconfirmed");
            }
            return cancellation;
        }
        cancelAttempted = true;
        cancellation = query.cancel();
        return cancellation;
    }

    /** Closes owned Flight resources and requests cancellation once if the result was abandoned. */
    @Override
    public void close() {
        if (closed) return;
        closed = true;
        current = null;
        try {
            closeSource();
        } catch (RuntimeException | Error failure) {
            try {
                cancelAbandoned();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        cancelAbandoned();
    }

    private void cancelAbandoned() {
        if (!terminalObserved && !cancelAttempted && cancel() == CancelOutcome.NOT_FOUND) {
            throw new PangrovaClientException("METADATA_CANCEL_UNCONFIRMED",
                    "Catalog query cancellation could not establish its outcome", null);
        }
    }

    private void closeSource() {
        if (source != null) {
            var owned = source;
            source = null;
            owned.close();
        }
    }

    private void closePreserving(Throwable failure) {
        try {
            close();
        } catch (RuntimeException | Error cleanup) {
            if (cleanup != failure) failure.addSuppressed(cleanup);
        }
    }

    static void requireFinished(QueryStatusResponse status) {
        if (status.lifecycleState() != QueryLifecycleState.FINISHED) throw queryFailure(status);
    }

    static PangrovaClientException queryFailure(QueryStatusResponse status) {
        var error = status.error();
        return new PangrovaClientException(error != null && error.errorCode() != null ? error.errorCode()
                : status.lifecycleState() == QueryLifecycleState.CANCELLED ? "QUERY_CANCELLED" : "QUERY_FAILED",
                error != null && error.message() != null ? error.message() : "Catalog metadata query did not finish",
                null);
    }
}
