package org.pangrova.persistence.query.postgresql.lineage;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.lineage.ExternalMediaInputReadReceipt;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryLineageExternalMediaReplayTest {
    @Test
    void currentOutboxTripAndHistoricalMediaFactReplayShareExactTypedProvenance() throws Exception {
        String stable = "a".repeat(64);
        String root = "b".repeat(64);
        String ordered = "c".repeat(64);
        var typed = new QueryLineageMetadata.Dataset("pangrova", "lake.ml.media", List.of(),
                new SourceSnapshot(null, stable), new ExternalMediaInputReadReceipt(root, ordered));
        var fact = fact(typed);
        String payload = QueryLineageFactSql.encode(fact);
        assertThat(QueryLineageFactSql.decode(payload)).isEqualTo(fact);

        var legacy = (ObjectNode) CanonicalJsonMapper.readTree(payload);
        var input = (ObjectNode) legacy.at("/lineage/inputs/0");
        input.remove("inputReadReceipt");
        ((ObjectNode) input.path("sourceSnapshot")).put("identity",
                "external-media-v1:" + stable + ":" + root + ":" + ordered);
        assertThat(QueryLineageFactSql.decode(legacy.toString())).isEqualTo(fact);
        assertThat(QueryLineageFactSql.decode(legacy.toString()).eventId()).isEqualTo(fact.eventId());
    }

    @Test
    void onlyTheNewReceiptCanBeAbsentAndUnknownOrCorruptedMetadataStillFailsClosed() throws Exception {
        var ordinary = fact(new QueryLineageMetadata.Dataset("pangrova", "lake.ml.media", List.of(),
                new SourceSnapshot("iceberg", "9")));
        var historical = (ObjectNode) CanonicalJsonMapper.readTree(QueryLineageFactSql.encode(ordinary));
        var input = (ObjectNode) historical.at("/lineage/inputs/0");
        input.remove("inputReadReceipt");
        assertThat(QueryLineageFactSql.decode(historical.toString())).isEqualTo(ordinary);
        input.putObject("inputReadReceipt").put("mediaRootSha256", "a".repeat(64));
        assertThatThrownBy(() -> QueryLineageFactSql.decode(historical.toString()))
                .hasMessageContaining("durable lineage input receipt");
        input.remove("inputReadReceipt");
        input.remove("sourceSnapshot");
        assertThatThrownBy(() -> QueryLineageFactSql.decode(historical.toString()))
                .hasMessageContaining("Invalid durable lineage fact");
    }

    private static QueryLineageFact fact(QueryLineageMetadata.Dataset input) {
        return new QueryLineageFact("pangrova", "sample-query", LineageEventType.COMPLETE, 1_000L,
                null, null, new QueryLineageMetadata(List.of(input), List.of()));
    }
}
