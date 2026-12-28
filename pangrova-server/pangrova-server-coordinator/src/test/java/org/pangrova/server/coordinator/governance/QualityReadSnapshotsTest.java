package org.pangrova.server.coordinator.governance;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.exception.GovernanceQueryException;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.query.api.lineage.QueryLineageMetadata.Dataset;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QualityReadSnapshotsTest {
    private static final QualityReadRequest COUNT = new QualityReadRequest(17L, "Catalog", "schema", "a.b",
            UUID.randomUUID(), "id > 0", QualityQueryType.COUNTS, Map.of());
    private static final Dataset TARGET = new Dataset("pangrova", "Catalog.schema.a.b", List.of(),
            new SourceSnapshot("iceberg", "19"));
    private static final Dataset OTHER = new Dataset("pangrova", "Aux.schema.lookup", List.of(),
            new SourceSnapshot("paimon", "24"));

    @Test
    void canonicalSelectorsRetainQuotedTargetAndAllAdditionalInputVersions() {
        var revisions = QualityReadSnapshots.observed("query", COUNT, completed(TARGET, OTHER));
        var request = new QualityReadRequest(17L, COUNT.catalog(), COUNT.schema(), COUNT.table(), COUNT.tableId(),
                COUNT.expression(), QualityQueryType.SAMPLES, revisions);
        assertThat(QualityReadSnapshots.selectors(request))
                .containsExactlyInAnyOrderEntriesOf(Map.of("catalog.schema.\"a.b\"", 19L, "aux.schema.lookup", 24L));
    }

    @Test
    void incompleteOrConflictingTerminalEvidenceIsRejected() {
        var changed = new Dataset("pangrova", TARGET.name(), List.of(), new SourceSnapshot("iceberg", "20"));
        var unpinned = new Dataset("pangrova", OTHER.name(), List.of(), null);
        for (var fact : List.of(completed(OTHER), completed(TARGET, changed), completed(TARGET, unpinned),
                new QueryLineageFact("ns", "query", LineageEventType.START, 1, null, null,
                        completed(TARGET).lineage()))) {
            assertThatThrownBy(() -> QualityReadSnapshots.observed("query", COUNT, fact))
                    .isInstanceOf(GovernanceQueryException.class);
        }
        assertThatThrownBy(() -> QualityReadSnapshots.observed("other", COUNT, completed(TARGET)))
                .isInstanceOf(GovernanceQueryException.class);
    }

    @Test
    void zeroCountsRequireAnExplicitOwnedEmptyTargetAndItsExactCompletedLineage() {
        var target = java.util.Optional.of(new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                COUNT.catalog(), COUNT.schema(), COUNT.table()));
        var zero = new org.pangrova.governance.api.quality.QualityQueryResult(0, 0, List.of(), Map.of());
        var fact = completed(new Dataset("pangrova", TARGET.name(), List.of(), null));
        assertThat(QualityReadSnapshots.observed("query", COUNT, fact, target, zero)).isEmpty();
        assertThatThrownBy(() -> QualityReadSnapshots.observed("query", COUNT, fact, java.util.Optional.empty(), zero))
                .isInstanceOf(GovernanceQueryException.class);
        for (var invalid : List.of(completed(), completed(OTHER), completed(TARGET), completed(TARGET, OTHER))) {
            assertThatThrownBy(() -> QualityReadSnapshots.observed("query", COUNT, invalid, target, zero))
                    .isInstanceOf(GovernanceQueryException.class);
        }
        var one = new org.pangrova.governance.api.quality.QualityQueryResult(1, 0, List.of(), Map.of());
        assertThatThrownBy(() -> QualityReadSnapshots.observed("query", COUNT, fact, target, one))
                .isInstanceOf(GovernanceQueryException.class);
    }

    private static QueryLineageFact completed(Dataset... datasets) {
        return new QueryLineageFact("ns", "query", LineageEventType.COMPLETE, 1, null, null,
                new QueryLineageMetadata(List.of(datasets), List.of()));
    }
}
