package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.governance.api.enums.ColumnDerivationKind;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.lineage.ExternalMediaInputReadReceipt;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.metastore.client.LineageDeliveryClient.Event;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.query.api.lineage.QueryLineageMetadata.Column;
import org.pangrova.query.api.lineage.QueryLineageMetadata.Dataset;
import org.pangrova.query.api.lineage.QueryLineageMetadata.SourceColumn;

import java.io.UncheckedIOException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaLineageOutboxTest {
    @Test
    void preservesSnapshotDerivationOriginalTimeAndLogicalIdentity() {
        var sources = List.of(new SourceColumn("lake", "events", "id"));
        var columns = List.of(new Column("n", sources, ColumnDerivationKind.AGGREGATE));
        var input = new Dataset("lake", "events", List.of(), new SourceSnapshot("iceberg", "91"));
        var output = new Dataset("lake", "summary", columns, null);
        var datasets = new QueryLineageMetadata(List.of(input), List.of(output));
        for (var phase : LineageEventType.values()) {
            var fact = new QueryLineageFact("ns", "q", phase, 100, "SELECT count(*) FROM events",
                    phase == LineageEventType.FAIL ? "failure" : null, datasets);
            var body = MetaLineageOutbox.event(fact);
            var decoded = MetaLineageOutbox.decode(body);
            assertThat(decoded).isEqualTo(fact);
            assertThat(decoded.eventId()).isEqualTo(fact.eventId());
            assertThat(body.terminal()).isEqualTo(phase != LineageEventType.START);
        }
    }

    @Test
    void rejectsRebindingEvenWhenTheBodyIsIntact() {
        var event = MetaLineageOutbox.event(new QueryLineageFact("ns", "q", LineageEventType.START, 1,
                "SELECT 1", null, QueryLineageMetadata.empty()));
        for (var changed : List.of(new Event("other", "q", false, event.body()),
                new Event("ns", "another", false, event.body()), new Event("ns", "q", true, event.body()),
                new Event("ns", "q", false, event.body().concat(ByteString.copyFromUtf8("X"))))) {
            assertThatThrownBy(() -> MetaLineageOutbox.decode(changed)).isInstanceOf(UncheckedIOException.class);
        }
    }

    @Test
    void replayRetainsOneOriginalStartAndNeverBindsTheCandidate() {
        var request = new QueryAcceptanceRequest("alice", "a".repeat(64), "b".repeat(64));
        var accepted = QueryAcceptance.pending(request, "original", QueryAcceptance.DEFAULT_RETENTION_MS);
        var starts = new java.util.ArrayList<Event>();
        for (String candidate : List.of("original", "replay")) {
            var result = new QueryAcceptanceAdmission(candidate.equals("original"), accepted);
            var observed = MetaQueryJournalLifecycle.bindAccepted(candidate, result,
                    receipt -> starts.add(MetaLineageOutbox.event(new QueryLineageFact(
                            "lake", candidate, LineageEventType.START, 100, "SELECT 1", null,
                            QueryLineageMetadata.empty()))));
            assertThat(observed.acceptance().receipt().queryId()).isEqualTo("original");
        }
        assertThat(starts).extracting(Event::queryId).containsExactly("original");
        assertThatThrownBy(() -> MetaQueryJournalLifecycle.bindAccepted("replay",
                new QueryAcceptanceAdmission(true, accepted), ignored -> {
                    throw new AssertionError("Foreign START must not be published");
                })).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void externalMediaReceiptRequiresTypedProvenanceAndAnExactEventIdentity() throws Exception {
        var input = new Dataset("pangrova", "lake.ml.media", List.of(), new SourceSnapshot(null, "a".repeat(64)),
                new ExternalMediaInputReadReceipt("b".repeat(64), "c".repeat(64)));
        var fact = media(input);
        var event = MetaLineageOutbox.event(fact);
        var decoded = MetaLineageOutbox.decode(event);
        assertThat(decoded).isEqualTo(fact);
        assertThat(decoded.eventId()).isEqualTo(fact.eventId());
        var json = CanonicalJsonMapper.readTree(event.body().toStringUtf8());
        var dataset = (ObjectNode) json.at("/lineage/inputs/0");
        dataset.remove("inputReadReceipt");
        ((ObjectNode) dataset.path("sourceSnapshot")).put("identity",
                "external-media-v1:" + "a".repeat(64) + ":" + "b".repeat(64) + ":" + "c".repeat(64));
        reject(event, json.toString());
    }

    @Test
    void explicitNullDiffersFromAbsentUnknownOrCorruptedMetadata() throws Exception {
        var fact = media(new Dataset("pangrova", "lake.ml.media", List.of(), new SourceSnapshot("iceberg", "9")));
        var event = MetaLineageOutbox.event(fact);
        assertThat(MetaLineageOutbox.decode(event)).isEqualTo(fact);
        var json = CanonicalJsonMapper.readTree(event.body().toStringUtf8());
        var dataset = (ObjectNode) json.at("/lineage/inputs/0");
        dataset.put("unknown", "untrusted");
        reject(event, json.toString());
        dataset.remove("unknown");
        dataset.remove("inputReadReceipt");
        reject(event, json.toString());
        dataset.putObject("inputReadReceipt").put("mediaRootSha256", "a".repeat(64));
        reject(event, json.toString());
        dataset.putNull("inputReadReceipt");
        dataset.remove("sourceSnapshot");
        reject(event, json.toString());
    }

    private static QueryLineageFact media(Dataset input) {
        return new QueryLineageFact("pangrova", "sample-query", LineageEventType.COMPLETE, 1_000L,
                null, null, new QueryLineageMetadata(List.of(input), List.of()));
    }

    private static void reject(Event event, String body) {
        var altered = new Event(event.namespace(), event.queryId(), event.terminal(), ByteString.copyFromUtf8(body));
        assertThatThrownBy(() -> MetaLineageOutbox.decode(altered)).isInstanceOf(UncheckedIOException.class);
    }
}
