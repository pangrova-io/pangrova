package org.pangrova.persistence.query.postgresql.transaction;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcSourceJsonTest {
    @Test
    void canonicalReceiptRoundTripsExactNanosecondsAndUnknownRanges() throws Exception {
        var first = new CdcSourceCommitIdentity.OffsetRange("orders", 0, 3, 8);
        var second = new CdcSourceCommitIdentity.OffsetRange("orders", 1, 8, 9);
        var instant = Instant.ofEpochSecond(-1, 123456789);
        var evidence = new CdcCommitEventTimeEvidence("canal-json", List.of(
                new CdcCommitEventTimeEvidence.RangeEvidence(second, 1, 1, 0, 0,
                        Optional.empty(), Optional.empty()),
                new CdcCommitEventTimeEvidence.RangeEvidence(first, 2, 0, 3, 1,
                        Optional.of(instant), Optional.of(instant.plusNanos(1)))));
        var source = new CdcSourceCommitIdentity("orders", "checkpoint", List.of(second, first), Optional.of(evidence), Optional.empty(), Optional.empty());
        String ranges = CdcSourceJson.encodeRanges(source);
        String encoded = CdcSourceJson.encodeEvidence(evidence);
        assertThat(CdcSourceJson.decode(source.streamId(), source.sourceEpoch(), ranges, encoded, null, null, null)).isEqualTo(source);
        assertThat(CdcSourceJson.decode(source.streamId(), source.sourceEpoch(), ranges, null, null, null, null).eventTimeEvidence())
                .isEmpty();
        assertThatThrownBy(() -> CdcSourceJson.decode(source.streamId(), source.sourceEpoch(), ranges,
                encoded.replace("\"version\":1", "\"version\":2"), null, null, null))
                .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("Invalid CDC event-time evidence");
        assertThatThrownBy(() -> CdcSourceJson.decode(source.streamId(), source.sourceEpoch(), ranges,
                encoded.replace("\"nanos\":123456789", "\"nanos\":1000000000"), null, null, null))
                .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("nanoseconds out of bounds");
    }
    @Test
    void originalPhysicalSourcePairIsExactAndNeverInferredFromLegacyFields() throws Exception {
        var expected = new CdcSourceCommitIdentity("orders", "checkpoint",
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 0, 5)),
                Optional.empty(), Optional.empty(),
                Optional.of(new org.pangrova.common.cdc.CdcSourceIncarnation("kafka", "cluster/topic-id")));
        String ranges = CdcSourceJson.encodeRanges(expected);
        assertThat(CdcSourceJson.decode("orders", "checkpoint", ranges, null, null, "kafka", "cluster/topic-id"))
                .isEqualTo(expected);
        assertThat(CdcSourceJson.decode("orders", "checkpoint", ranges, null, null, null, null).physicalSource())
                .isEmpty();
        assertThatThrownBy(() -> CdcSourceJson.decode("orders", "checkpoint", ranges, null, null, "kafka", null))
                .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("incomplete physical evidence");
        assertThatThrownBy(() -> CdcSourceJson.decode("orders", "checkpoint", ranges, null, null, null, "cluster/topic-id"))
                .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("incomplete physical evidence");
    }
}
