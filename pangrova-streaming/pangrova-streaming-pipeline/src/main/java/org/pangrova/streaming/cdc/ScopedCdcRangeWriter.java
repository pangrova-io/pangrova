package org.pangrova.streaming.cdc;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.enums.CdcOperation;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;

/**
 * Retains the original Worker's admitted operation check across private batch
 * and ordered range staging. Position-aware sinks receive complete records,
 * but no additional operation or publication authorization.
 */
@Internal
public final class ScopedCdcRangeWriter {
    private ScopedCdcRangeWriter() {}

    /** Wraps the given writer with the existing admitted operation predicate. */
    public static CdcRangeBatchWriter restrict(
            CdcRangeBatchWriter delegate, Predicate<CdcOperation> allowed) {
        Objects.requireNonNull(delegate, "CDC writer");
        Objects.requireNonNull(allowed, "admitted operations");
        if (delegate instanceof PositionedCdcRangeWriter positioned) {
            return new PositionedWriter(positioned, allowed);
        }
        return new Writer(delegate, allowed);
    }

    private static void requireAllowed(CdcEnvelope envelope, Predicate<CdcOperation> allowed) {
        if (!allowed.test(envelope.operation())) {
            throw new IllegalArgumentException("CDC stream is not authorized for " + envelope.operation());
        }
    }

    private static class Writer implements CdcRangeBatchWriter {
        private final CdcRangeBatchWriter delegate;
        private final Predicate<CdcOperation> allowed;

        private Writer(CdcRangeBatchWriter delegate, Predicate<CdcOperation> allowed) {
            this.delegate = delegate;
            this.allowed = allowed;
        }

        @Override
        public List<byte[]> writeBatch(List<CdcEnvelope> envelopes) {
            envelopes.forEach(envelope -> requireAllowed(envelope, allowed));
            return delegate.writeBatch(envelopes);
        }

        @Override
        public boolean coalescesShortPolls() {
            return delegate.coalescesShortPolls();
        }

        @Override
        public boolean requiresSingleRange() {
            return delegate.requiresSingleRange();
        }

        @Override
        public Optional<OrderedRange> openOrderedRange() {
            return delegate.openOrderedRange().map(range -> {
                if (range instanceof PositionedCdcRangeWriter.PositionedOrderedRange positioned) {
                    return new PositionedRange(positioned, allowed);
                }
                return new Range(range, allowed);
            });
        }
    }

    private static final class PositionedWriter extends Writer implements PositionedCdcRangeWriter {
        private final PositionedCdcRangeWriter delegate;
        private final Predicate<CdcOperation> allowed;

        private PositionedWriter(PositionedCdcRangeWriter delegate, Predicate<CdcOperation> allowed) {
            super(delegate, allowed);
            this.delegate = delegate;
            this.allowed = allowed;
        }

        @Override
        public List<byte[]> writePositionedBatch(List<CdcPositionedRecord> records) {
            records.forEach(record -> record.envelopes().forEach(envelope -> requireAllowed(envelope, allowed)));
            return delegate.writePositionedBatch(records);
        }
    }

    private static class Range implements CdcRangeBatchWriter.OrderedRange {
        private final CdcRangeBatchWriter.OrderedRange delegate;
        private final Predicate<CdcOperation> allowed;

        private Range(CdcRangeBatchWriter.OrderedRange delegate, Predicate<CdcOperation> allowed) {
            this.delegate = delegate;
            this.allowed = allowed;
        }

        @Override
        public void append(List<CdcEnvelope> envelopes) {
            envelopes.forEach(envelope -> requireAllowed(envelope, allowed));
            delegate.append(envelopes);
        }

        @Override
        public List<byte[]> finish() {
            return delegate.finish();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    private static final class PositionedRange extends Range
            implements PositionedCdcRangeWriter.PositionedOrderedRange {
        private final PositionedCdcRangeWriter.PositionedOrderedRange delegate;
        private final Predicate<CdcOperation> allowed;

        private PositionedRange(PositionedCdcRangeWriter.PositionedOrderedRange delegate,
                Predicate<CdcOperation> allowed) {
            super(delegate, allowed);
            this.delegate = delegate;
            this.allowed = allowed;
        }

        @Override
        public boolean observesDeclaredKeys() {
            return delegate.observesDeclaredKeys();
        }

        @Override
        public boolean observesImageSchemas() {
            return delegate.observesImageSchemas();
        }

        @Override
        public void appendPositioned(List<CdcPositionedRecord> records) {
            records.forEach(record -> record.envelopes().forEach(envelope -> requireAllowed(envelope, allowed)));
            delegate.appendPositioned(records);
        }
    }
}
