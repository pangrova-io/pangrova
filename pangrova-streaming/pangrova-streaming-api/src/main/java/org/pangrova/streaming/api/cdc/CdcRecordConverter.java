package org.pangrova.streaming.api.cdc;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.streaming.api.source.SourceRecord;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;

/**
 * SPI for deserializing raw source records into CDC envelopes.
 *
 * <p>Implementations handle format-specific parsing (Debezium JSON, Canal JSON,
 * Maxwell JSON, Avro, etc.) and produce a uniform {@link CdcEnvelope} output.
 * The pipeline selects the converter based on the FORMAT clause in CREATE STREAM.</p>
 *
 * <p>Implementations must be stateless and thread-safe.</p>
 */
@Experimental
public interface CdcRecordConverter {

    /**
     * Unique format identifier (e.g., "debezium-json", "canal-json", "maxwell-json").
     *
     * @return non-null format identifier
     */
    String formatId();

    /**
     * Decode every data change in one exact source record, or its explicit supported control kind.
     * Malformed records and unsupported controls must be rejected, never represented as an empty change.
     */
    CdcDecodedRecord decode(SourceRecord record);

    /**
     * Optionally observes supported declarations in an actual source record.
     * This separate, read-only operation never qualifies producer affinity or mutation ordering,
     * and is not a substitute for decoding the record. Ordinary decoding need not inspect this
     * metadata. Existing or unsupported providers return no evidence.
     */
    default CdcDeclaredSourceEvidence observeDeclaredSourceEvidence(SourceRecord record) {
        return CdcDeclaredSourceEvidence.empty();
    }

    /**
     * Observes just the original typed transport key, when that is the caller's only required
     * declaration. Providers may avoid parsing the record value or unrelated transaction facts.
     * This never qualifies producer routing or target key ownership.
     */
    default Optional<CdcDeclaredSourceEvidence.TransportKey> observeDeclaredTransportKey(SourceRecord record) {
        return observeDeclaredSourceEvidence(record).transportKey();
    }

    /**
     * Observes both original image declarations of a schema-bearing source record.
     * This is optional, read-only and not publication or source ownership proof.
     * Schema-less/unsupported providers never infer a type from an actual null.
     */
    default Optional<CdcSourceImageSchema> observeImageSchema(SourceRecord record) {
        return Optional.empty();
    }

    /** Decodes whole source records, routing an entire failed record to the dead-letter callback. */
    default List<CdcEnvelope> convertBatch(List<SourceRecord> records,
                                           BiConsumer<SourceRecord, Exception> deadLetter) {
        List<CdcEnvelope> results = new ArrayList<>();
        for (SourceRecord record : records) {
            try {
                results.addAll(decode(record).requireSourceRecord(record).envelopes());
            } catch (Exception e) {
                deadLetter.accept(record, e);
            }
        }
        return results;
    }
}
