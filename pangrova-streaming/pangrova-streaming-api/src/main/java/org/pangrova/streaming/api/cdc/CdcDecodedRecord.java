package org.pangrova.streaming.api.cdc;

import org.pangrova.streaming.api.enums.CdcDecodedRecordKind;
import java.util.List;
import java.util.Objects;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;

/** Complete decoding of one source record, never a first-row approximation. */
@Experimental
public record CdcDecodedRecord(CdcDecodedRecordKind kind, List<CdcEnvelope> envelopes) {

    public CdcDecodedRecord {
        Objects.requireNonNull(kind, "kind");
        envelopes = List.copyOf(envelopes);
        if ((kind == CdcDecodedRecordKind.DATA_CHANGE) != !envelopes.isEmpty()) {
            throw new IllegalArgumentException("CDC data changes require rows; control events do not carry rows");
        }
    }

    /** Validates the decoded control against the actual keyed source record. */
    public CdcDecodedRecord requireSourceRecord(SourceRecord record) {
        Objects.requireNonNull(record, "record");
        if ((record.value() == null) != (kind == CdcDecodedRecordKind.TOMBSTONE)
                || (kind == CdcDecodedRecordKind.TOMBSTONE && record.key() == null)) {
            throw new CdcRecordConversionException("CDC decoded control does not match its actual source record", null);
        }
        return this;
    }

    public static CdcDecodedRecord data(List<CdcEnvelope> envelopes) {
        return new CdcDecodedRecord(CdcDecodedRecordKind.DATA_CHANGE, envelopes);
    }

    public static CdcDecodedRecord tombstone() {
        return new CdcDecodedRecord(CdcDecodedRecordKind.TOMBSTONE, List.of());
    }
}
