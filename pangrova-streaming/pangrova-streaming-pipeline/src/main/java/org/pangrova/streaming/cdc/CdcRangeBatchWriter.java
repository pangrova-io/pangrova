package org.pangrova.streaming.cdc;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.streaming.api.cdc.CdcEnvelope;

import java.util.List;
import java.util.Optional;

/** Writes decoded CDC envelopes without publishing the target catalog snapshot. */
@FunctionalInterface
@Experimental
public interface CdcRangeBatchWriter {

    /**
     * Stages one decoded batch and returns the exact commit fragments it produced.
     * An empty batch is a fully traversed, zero-row range and must still finish the
     * owning connector's typed write contract. The caller persists the exact fragments
     * and publishes them through the distributed write journal; this writer must not
     * acknowledge source offsets.
     */
    List<byte[]> writeBatch(List<CdcEnvelope> envelopes);

    /**
     * Opens one private ordered writer across source polls. The session consumes each chunk
     * synchronously and returns fragments only after the entire admitted range is traversed.
     * Writers without a streaming session retain the bounded single-batch contract.
     */
    default Optional<OrderedRange> openOrderedRange() {
        return Optional.empty();
    }

    interface OrderedRange extends AutoCloseable {
        void append(List<CdcEnvelope> envelopes);

        List<byte[]> finish();

        /** Releases the writer, aborting any unfinished range. */
        @Override
        void close();
    }

    /**
     * Whether independent append rows from short source polls can share one bounded staged batch.
     * Only an exact append allocation may opt in; mutation and generic writers keep their own boundaries.
     */
    default boolean coalescesShortPolls() {
        return false;
    }

    /** Whether dependent row changes from one source range must share a single staged batch. */
    default boolean requiresSingleRange() {
        return false;
    }
}
