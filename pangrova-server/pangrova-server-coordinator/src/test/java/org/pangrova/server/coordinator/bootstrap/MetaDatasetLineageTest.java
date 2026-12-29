package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.OwnedFact;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.Scope;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class MetaDatasetLineageTest {
    private static final Scope OWNER = new Scope("ns", "tenant", "alice");

    @Test
    void authenticatesAndMatchesDatasetRoleBeforeSelectingTheNewestTerminalFacts() {
        var selected = new MetaDatasetLineage(OWNER, "input", 2, true);
        selected.add(row(new Scope("ns", "tenant", "bob"), "foreign", 101));
        selected.add(row(new Scope("ns", "other", "alice"), "tenant", 102));
        selected.add(row(new Scope("other", "tenant", "alice"), "namespace", 103));
        selected.add(row(OWNER, "old", 10));
        selected.add(row(OWNER, "current", 62));
        selected.add(row(OWNER, "older", 4));
        selected.add(row(OWNER, "newest", 72));
        assertThat(selected.results()).extracting(r -> r.fact().queryId()).containsExactly("newest", "current");
        var target = new MetaDatasetLineage(OWNER, "input", 1, false);
        target.add(row(OWNER, "same", 108));
        assertThat(target.results()).isEmpty();
    }

    @Test
    void tiedEventsUseUnsignedIdentifierOrderEvenWhenTheyArriveOnDifferentPages() {
        var target = new MetaDatasetLineage(OWNER, "output", 3, false);
        var rows = Stream.iterate(1, i -> i + 1).limit(64).map(i -> row(OWNER, "query-" + i, 9)).toList();
        rows.forEach(target::add);
        var ids = rows.stream().map(r -> r.fact().eventId().toString()).sorted(java.util.Comparator.reverseOrder())
                .limit(3).toList();
        assertThat(target.results()).extracting(r -> r.fact().eventId().toString()).isEqualTo(ids);
    }

    private static OwnedFact row(Scope owner, String id, long timestamp) {
        var input = new QueryLineageMetadata.Dataset("catalog", "input", List.of(), null);
        var output = new QueryLineageMetadata.Dataset("catalog", "output", List.of(), null);
        return new OwnedFact(owner, new QueryLineageFact(owner.namespace(), id, LineageEventType.COMPLETE,
                timestamp, null, null, new QueryLineageMetadata(List.of(input), List.of(output))));
    }
}
