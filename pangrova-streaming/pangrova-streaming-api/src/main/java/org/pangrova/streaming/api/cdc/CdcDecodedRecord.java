package org.pangrova.streaming.api.cdc;

import java.util.List;
import java.util.Objects;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;

/** Complete decoding of one source record, never a first-row approximation. */
@Experimental
public record CdcDecodedRecord(Kind kind, List<CdcEnvelope> envelopes) {
    public enum Kind { DATA_CHANGE, TOMBSTONE }

    public CdcDecodedRecord {
        Objects.requireNonNull(kind, "kind");
        envelopes = List.copyOf(envelopes);
        if ((kind == Kind.DATA_CHANGE) != !envelopes.isEmpty()) {
            throw new IllegalArgumentException("CDC data changes require rows; control events do not carry rows");
        }
    }

    /** Validates the decoded control against the actual keyed source record. */
    public CdcDecodedRecord requireSourceRecord(SourceRecord record) {
        Objects.requireNonNull(record, "record");
        if ((record.value() == null) != (kind == Kind.TOMBSTONE)
                || (kind == Kind.TOMBSTONE && record.key() == null)) {
            throw new CdcRecordConversionException("CDC decoded control does not match its actual source record", null);
        }
        return this;
    }

    public static CdcDecodedRecord data(List<CdcEnvelope> envelopes) {
        return new CdcDecodedRecord(Kind.DATA_CHANGE, envelopes);
    }

    public static CdcDecodedRecord tombstone() {
        return new CdcDecodedRecord(Kind.TOMBSTONE, List.of());
    }
}
