package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.ColumnDerivationKind;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.metastore.client.LineageDeliveryClient.Event;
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
}
