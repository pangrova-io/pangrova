package org.pangrova.streaming.cdc;

import org.pangrova.batch.api.page.Page;
import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.types.value.TypedRow;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Stages CDC batches through the exact connector output handle bound to the task.
 *
 * <p>Connectors with CDC row-kind support stage all operations in one sink.
 * Connectors with append sinks can stage INSERT events. The Coordinator publishes
 * the resulting fragments through the journaled write path.</p>
 */
public final class BoundCdcPageSinkWriter implements CdcRangeBatchWriter {

    private final ConnectorPageSinkProvider sinkProvider;
    private final ConnectorSession session;
    private final ConnectorOutputTableHandle outputHandle;

    public BoundCdcPageSinkWriter(
            ConnectorPageSinkProvider sinkProvider,
            ConnectorSession session,
            ConnectorOutputTableHandle outputHandle) {
        this.sinkProvider = java.util.Objects.requireNonNull(sinkProvider, "sinkProvider");
        this.session = java.util.Objects.requireNonNull(session, "session");
        this.outputHandle = java.util.Objects.requireNonNull(outputHandle, "outputHandle");
    }

    @Override
    public List<byte[]> writeBatch(List<CdcEnvelope> envelopes) {
        // The durable output allocation selects the operation, not the current batch's rows.
        // A MERGE with only INSERT rows or no visible rows is still a MERGE.
        if ("INSERT".equals(outputHandle.writeMode())) {
            if (requiresSingleRange()
                    || envelopes.stream().anyMatch(envelope -> envelope.operation() != CdcOperation.INSERT)) {
                throw new UnsupportedOperationException("CDC INSERT allocation cannot stage UPDATE/DELETE");
            }
            return List.of(stageInserts(envelopes));
        }
        if (!"MERGE".equals(outputHandle.writeMode())) {
            throw new UnsupportedOperationException(
                    "Unsupported CDC output allocation mode: " + outputHandle.writeMode());
        }
        try (var range = openMergeRange(false)) {
            range.append(envelopes);
            return range.finish();
        }
    }

    @Override
    public Optional<OrderedRange> openOrderedRange() {
        return requiresSingleRange() && "MERGE".equals(outputHandle.writeMode())
                ? Optional.of(openMergeRange(true)) : Optional.empty();
    }

    private OrderedRange openMergeRange(boolean observeDeclaredKey) {
        ConnectorCdcPageSink sink;
        try {
            sink = sinkProvider.createCdcPageSink(
                    ConnectorTransactionHandle.empty(), session, outputHandle);
        } catch (UnsupportedOperationException noRowKindSink) {
            throw new UnsupportedOperationException(
                    "Connector does not support atomic CDC MERGE row-kind staging", noRowKindSink);
        }
        if (!observeDeclaredKey) {
            return new MergeRange(sink);
        }
        try {
            var key = List.copyOf(sink.targetKeyColumns());
            return key.isEmpty() ? new MergeRange(sink) : new DeclaredKeyMergeRange(sink, key);
        } catch (RuntimeException | Error failure) {
            try (sink) {
                sink.abort();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private static class MergeRange implements OrderedRange {
        private final ConnectorCdcPageSink sink;
        private boolean finished;
        private boolean closed;

        private MergeRange(ConnectorCdcPageSink sink) {
            this.sink = sink;
        }

        @Override
        public void append(List<CdcEnvelope> envelopes) {
            requireOpen();
            for (CdcEnvelope envelope : envelopes) {
                appendEnvelope(envelope, Optional.empty());
            }
        }

        final void appendEnvelope(CdcEnvelope envelope, Optional<CdcRow> stableKey) {
            requireOpen();
            switch (envelope.operation()) {
                case INSERT -> sink.appendRow(toTypedRow(requireRow(envelope.after(), "after"), stableKey),
                        CdcRowKind.INSERT);
                case DELETE -> sink.appendRow(toTypedRow(requireRow(envelope.before(), "before"), stableKey),
                        CdcRowKind.DELETE);
                case UPDATE -> {
                    sink.appendRow(toTypedRow(requireRow(envelope.before(), "before"), stableKey),
                            CdcRowKind.UPDATE_BEFORE);
                    sink.appendRow(toTypedRow(requireRow(envelope.after(), "after"), stableKey),
                            CdcRowKind.UPDATE_AFTER);
                }
                default -> throw new IllegalStateException(
                        "Unhandled CDC operation: " + envelope.operation());
            }
        }

        @Override
        public List<byte[]> finish() {
            requireOpen();
            var fragments = List.of(sink.finishWithMetadata());
            finished = true;
            return fragments;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            try (sink) {
                if (!finished) {
                    sink.abort();
                }
            }
        }

        private void requireOpen() {
            if (finished || closed) {
                throw new IllegalStateException("CDC ordered writer has stopped accepting rows");
            }
        }
    }

    private static final class DeclaredKeyMergeRange extends MergeRange
            implements PositionedCdcRangeWriter.PositionedOrderedRange {
        private final List<Column> key;

        private DeclaredKeyMergeRange(ConnectorCdcPageSink sink, List<Column> key) {
            super(sink);
            this.key = key;
        }

        @Override
        public boolean observesDeclaredKeys() {
            return true;
        }

        @Override
        public boolean observesImageSchemas() {
            return false;
        }

        @Override
        public void appendPositioned(List<CdcPositionedRecord> records) {
            for (var record : records) {
                for (var envelope : record.envelopes()) {
                    // Only a single-row source declaration whose complete images agree can
                    // supply an exact destination-domain key. Ordinary source order and every
                    // before/after image remain authoritative even without an observation.
                    var stable = record.envelopes().size() == 1 ? record.declaredSource().transportKey()
                            .flatMap(transport -> CdcTargetKeyMatcher.matchStableKey(transport, envelope, key))
                            : Optional.<CdcRow>empty();
                    appendEnvelope(envelope, stable);
                }
            }
        }
    }

    @Override
    public boolean coalescesShortPolls() {
        return "INSERT".equals(outputHandle.writeMode()) && !requiresSingleRange();
    }

    @Override
    public boolean requiresSingleRange() {
        return outputHandle.requiresSingleCdcRange();
    }

    private byte[] stageInserts(List<CdcEnvelope> envelopes) {
        List<CdcRow> rows = envelopes.stream().map(envelope -> requireRow(envelope.after(), "after")).toList();
        try (ConnectorPageSink sink = sinkProvider.createCdcAppendPageSink(
                ConnectorTransactionHandle.empty(), session, outputHandle)) {
            try {
                appendInsertPages(sink, rows);
                return sink.finishWithMetadata();
            } catch (RuntimeException | Error failure) {
                try {
                    sink.abort();
                } catch (RuntimeException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }
    }

    private static CdcRow requireRow(CdcRow row, String image) {
        if (row == null) {
            throw new IllegalStateException("CDC envelope has no " + image + " image");
        }
        return row;
    }

    private static TypedRow toTypedRow(CdcRow row, Optional<CdcRow> stableKey) {
        TypedRow.Builder builder = TypedRow.builder();
        for (String column : row.columnNames()) {
            Object value = stableKey.filter(key -> key.containsColumn(column)).map(key -> key.get(column))
                    .orElseGet(() -> row.get(column));
            builder.putRaw(column, value);
        }
        return builder.build();
    }

    private static void appendInsertPages(ConnectorPageSink sink, List<CdcRow> rows) {
        // CDC source rows may change shape within one poll. Keep contiguous equal-shape rows in
        // one Page and retain source order in the same sink, rather than silently projecting
        // onto the first row or materializing a potentially sparse union of every row's fields.
        for (int start = 0; start < rows.size();) {
            var columns = rows.get(start).columnNames();
            int end = start + 1;
            while (end < rows.size() && columns.equals(rows.get(end).columnNames())) {
                end++;
            }
            sink.appendPage(toPage(List.copyOf(columns), rows.subList(start, end)));
            start = end;
        }
    }

    private static Page toPage(List<String> columns, List<CdcRow> rows) {
        List<TypedRow> typed = new ArrayList<>(rows.size());
        for (CdcRow row : rows) {
            TypedRow.Builder builder = TypedRow.builder();
            for (String column : columns) {
                builder.putRaw(column, row.get(column));
            }
            typed.add(builder.build());
        }
        return new Page(columns, typed);
    }
}
