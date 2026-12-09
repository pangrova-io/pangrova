package org.pangrova.client.http;

import org.pangrova.common.client.metadata.DatasetPage;
import org.pangrova.common.client.metadata.DatasetRangeRequest;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.transport.client.ResultCursor;
import org.pangrova.transport.client.ResultSchemaIdentity;

import java.util.Iterator;
import java.util.List;
import java.util.Objects;

/**
 * Single-consumer materialized range spanning successive admitted immutable pages.
 *
 * <p>Only one page is retained at a time and its accepted terminal close precedes the next
 * metadata plan. An ordinal identifies the delivered row; it is not an application
 * consumption acknowledgement or a server-side checkpoint.</p>
 */
public final class DatasetLogicalRangeCursor implements ResultCursor {
    private final DatasetClient client;
    private final DatasetRangeRequest request;
    private final QueryObservation observation;
    private final Iterator<DatasetPage> pages;
    private final List<ColumnDescriptor> columns;
    private final ResultSchemaIdentity schemaIdentity;
    private DatasetReadCursor page;
    private long position;
    private boolean onRow;
    private boolean complete;
    private boolean closed;

    DatasetLogicalRangeCursor(DatasetClient client, DatasetRangeRequest request, QueryObservation observation) {
        this.client = Objects.requireNonNull(client);
        this.request = Objects.requireNonNull(request);
        this.observation = Objects.requireNonNull(observation);
        pages = client.iteratePages(request, observation);
        position = request.start();
        page = openNextPage();
        columns = List.copyOf(page.columns());
        schemaIdentity = page.schemaIdentity();
    }

    /** Original immutable logical range, not a read lease or consumption receipt. */
    public DatasetRangeRequest range() { return request; }

    @Override
    public List<ColumnDescriptor> columns() { return columns; }

    public ResultSchemaIdentity schemaIdentity() { return schemaIdentity; }

    /** Returns the immutable global ordinal only while positioned on a delivered row. */
    public long ordinal() {
        requireRow();
        return position - 1;
    }

    /** True after the complete logical range has reached verified EOF. */
    public boolean complete() { return complete; }

    @Override
    public boolean next() {
        requireOpen();
        onRow = false;
        if (complete) {
            return false;
        }
        try {
            while (true) {
                if (page.next()) {
                    position++;
                    onRow = true;
                    return true;
                }
                if (page.completion().isEmpty() || position != page.range().orElseThrow().stop()) {
                    throw DatasetReadWire.invalid("Dataset logical range page did not complete its exact interval");
                }
                closePage();
                if (position == request.stop()) {
                    complete = true;
                    return false;
                }
                page = openNextPage();
                if (!schemaIdentity.equals(page.schemaIdentity())) {
                    throw DatasetReadWire.invalid("Dataset logical range schema differs between pages");
                }
            }
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, this);
            throw failure;
        }
    }

    @Override
    public Object value(int column) {
        requireRow();
        Objects.checkIndex(column, columns.size());
        try {
            return page.value(column);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, this);
            throw failure;
        }
    }

    private DatasetReadCursor openNextPage() {
        var planned = pages.next();
        if (planned.request().start() != position) {
            throw DatasetReadWire.invalid("Dataset logical range page differs from its completed ordinal");
        }
        return client.openRange(planned.request(), observation);
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("Dataset logical range cursor is closed");
        }
    }

    private void requireRow() {
        requireOpen();
        if (!onRow) {
            throw new IllegalStateException("Dataset logical range cursor is not on a row");
        }
    }

    /** Closes only the entered page; no later page is planned after consumer close. */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        onRow = false;
        closePage();
    }

    private void closePage() {
        var owned = page;
        page = null;
        if (owned != null) {
            owned.close();
        }
    }
}
