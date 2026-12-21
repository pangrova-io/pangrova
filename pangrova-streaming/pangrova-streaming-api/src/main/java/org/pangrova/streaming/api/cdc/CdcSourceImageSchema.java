package org.pangrova.streaming.api.cdc;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.types.DeclaredType;

import java.util.List;
import java.util.Objects;

/**
 * Read-only original source image declarations, preserving recursive field
 * identities, order and nullability without inferring them from a null value.
 * This is not proof of publication, offset ownership or write admission.
 */
@Experimental
public record CdcSourceImageSchema(String encodedRecordSha256, String declarationSha256,
        List<Images> envelopes) {

    public CdcSourceImageSchema {
        Sha256Digests.requireSha256(encodedRecordSha256, "encoded source record");
        Sha256Digests.requireSha256(declarationSha256, "source image declaration");
        envelopes = List.copyOf(envelopes);
        if (envelopes.isEmpty()) {
            throw new IllegalArgumentException("Source image schema requires decoded envelope declarations");
        }
    }

    /** Binds the ordered declarations to the same actual raw record and decoded cardinality. */
    public CdcSourceImageSchema requireRecord(SourceRecord record, int decodedRows) {
        if (record.value() == null || decodedRows != envelopes.size()
                || !Sha256Digests.matchesSha256(record.value(), encodedRecordSha256)) {
            throw new IllegalArgumentException("Source image schema differs from the actual decoded record");
        }
        return this;
    }

    /** Both image declarations exist even when a particular INSERT/DELETE image is absent. */
    public record Images(DeclaredType before, DeclaredType after) {
        public Images {
            requireRow(before);
            requireRow(after);
        }

        private static void requireRow(DeclaredType type) {
            Objects.requireNonNull(type, "source image declaration");
            if (!"ROW".equals(type.signature().base())) {
                throw new IllegalArgumentException("Source image declaration requires a typed row");
            }
        }
    }
}
