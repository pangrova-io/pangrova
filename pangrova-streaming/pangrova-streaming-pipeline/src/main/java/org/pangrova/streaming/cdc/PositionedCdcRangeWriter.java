package org.pangrova.streaming.cdc;

import org.pangrova.streaming.api.cdc.CdcEnvelope;

import java.util.List;

/**
 * Package-local range staging for a sink that needs exact source positions.
 * This is not a new source acknowledgement or publication port.
 */
interface PositionedCdcRangeWriter extends CdcRangeBatchWriter {

    List<byte[]> writePositionedBatch(List<CdcPositionedRecord> records);

    @Override
    default List<byte[]> writeBatch(List<CdcEnvelope> envelopes) {
        throw new IllegalStateException("Positioned CDC staging requires the admitted source record");
    }

    interface PositionedOrderedRange extends OrderedRange {
        void appendPositioned(List<CdcPositionedRecord> records);

        default boolean observesDeclaredKeys() {
            return false;
        }

        default boolean observesImageSchemas() {
            return true;
        }

        @Override
        default void append(List<CdcEnvelope> envelopes) {
            throw new IllegalStateException("Positioned CDC staging requires the admitted source record");
        }
    }
}
