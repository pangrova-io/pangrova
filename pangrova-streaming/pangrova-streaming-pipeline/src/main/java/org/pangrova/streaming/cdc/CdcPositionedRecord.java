package org.pangrova.streaming.cdc;

import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.source.SourceRecord;

import java.util.List;
import java.util.Objects;

/**
 * One complete decoded data record from an admitted source interval. The envelope
 * index is its decode ordinal; record positions come from the source reader, not
 * the converter's payload. Source incarnation is the range's bounded observation,
 * not an additional per-record or publication authorization.
 */
record CdcPositionedRecord(CdcSourceIncarnation source, String topic, int partition,
        long offset, List<CdcEnvelope> envelopes) {

    CdcPositionedRecord {
        Objects.requireNonNull(source, "source");
        if (topic == null || topic.isBlank() || partition < 0 || offset < 0) {
            throw new IllegalArgumentException("CDC positioned record requires a source position");
        }
        envelopes = List.copyOf(envelopes);
        if (envelopes.isEmpty()) {
            throw new IllegalArgumentException("CDC positioned record requires decoded data changes");
        }
    }

    static CdcPositionedRecord observed(CdcSourceIncarnation source, SourceRecord record,
            List<CdcEnvelope> envelopes) {
        return new CdcPositionedRecord(source, record.topic(), record.partition(), record.offset(), envelopes);
    }
}
