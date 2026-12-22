package org.pangrova.streaming.cdc;

import org.pangrova.common.cdc.CdcEventIdentity;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcSourceImageSchema;
import org.pangrova.streaming.api.source.SourceRecord;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * One complete decoded data record from an admitted source interval. The envelope
 * index is its decode ordinal; record positions come from the source reader, not
 * the converter's payload. Source incarnation is the range's bounded observation,
 * not an additional per-record or publication authorization.
 */
record CdcPositionedRecord(CdcSourceIncarnation source, String topic, int partition,
        long offset, List<CdcEnvelope> envelopes, Optional<CdcSourceImageSchema> imageSchema,
        CdcDeclaredSourceEvidence declaredSource) {

    CdcPositionedRecord {
        Objects.requireNonNull(source, "source");
        if (topic == null || topic.isBlank() || partition < 0 || offset < 0) {
            throw new IllegalArgumentException("CDC positioned record requires a source position");
        }
        envelopes = List.copyOf(envelopes);
        Objects.requireNonNull(imageSchema, "source image schema observation");
        Objects.requireNonNull(declaredSource, "source declaration observation");
        if (envelopes.isEmpty()) {
            throw new IllegalArgumentException("CDC positioned record requires decoded data changes");
        }
    }

    /** Stable logical identity of one decoded row, independent of its current attempt or schema revision. */
    String eventId(int ordinal) {
        Objects.checkIndex(ordinal, envelopes.size());
        return CdcEventIdentity.eventId(source, topic, partition, offset, ordinal);
    }

    /** One deterministic, opaque UUIDv8 per observed source partition, shared by retries. */
    UUID shardId() {
        return CdcEventIdentity.shardId(source, topic, partition);
    }

    static CdcPositionedRecord observed(CdcSourceIncarnation source, SourceRecord record,
            List<CdcEnvelope> envelopes, Optional<CdcSourceImageSchema> imageSchema) {
        return observed(source, record, envelopes, imageSchema, CdcDeclaredSourceEvidence.empty());
    }

    static CdcPositionedRecord observed(CdcSourceIncarnation source, SourceRecord record,
            List<CdcEnvelope> envelopes, Optional<CdcSourceImageSchema> imageSchema,
            CdcDeclaredSourceEvidence declaredSource) {
        imageSchema.ifPresent(schema -> schema.requireRecord(record, envelopes.size()));
        return new CdcPositionedRecord(source, record.topic(), record.partition(), record.offset(), envelopes,
                imageSchema, declaredSource);
    }
}
