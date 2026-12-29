package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.OwnedFact;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.Scope;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;
import org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    @Test
    void requiresCurrentExactOwnerBeforeOpeningTheAuditTraversal() {
        var traversal = new MetaDatasetLineage(OWNER, "input", 100, true);
        traversal.requireAccess(QueryAccess.scoped("alice", "tenant", () -> {}));
        for (var other : List.of(QueryAccess.byPrincipal("alice"),
                QueryAccess.scoped("bob", "tenant", () -> {}),
                QueryAccess.scoped("alice", "other", () -> {}))) {
            assertThatThrownBy(() -> traversal.requireAccess(other)).isInstanceOf(SecurityException.class);
        }
        var revoked = new IllegalStateException("membership revoked");
        var expired = QueryAccess.scoped("alice", "tenant", () -> { throw revoked; });
        assertThatThrownBy(() -> traversal.requireAccess(expired)).isSameAs(revoked);
    }

    @Test
    void validatesPageLimitsBeforeScanningAndExcludesStartsOnEitherSide() {
        for (int bound : new int[] {-1, 0, 101, Integer.MAX_VALUE}) {
            assertThatThrownBy(() -> new MetaDatasetLineage(OWNER, "input", bound, true))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (String invalid : List.of("", " ", "input" + (char) 0)) {
            assertThatThrownBy(() -> new MetaDatasetLineage(OWNER, invalid, 1, false))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var start = new OwnedFact(OWNER, new QueryLineageFact(OWNER.namespace(), "start", LineageEventType.START,
                999, "SELECT 1", null, QueryLineageMetadata.empty()));
        var source = new MetaDatasetLineage(OWNER, "input", 1, true);
        var target = new MetaDatasetLineage(OWNER, "output", 2, false);
        for (var member : List.of(row(OWNER, "first", 1), row(OWNER, "last", 2), start)) {
            source.add(member);
            target.add(member);
        }
        assertThat(source.results()).extracting(row -> row.fact().queryId()).containsExactly("last");
        assertThat(target.results()).extracting(row -> row.fact().queryId()).containsExactly("last", "first");
    }

    private static OwnedFact row(Scope owner, String id, long timestamp) {
        var input = new QueryLineageMetadata.Dataset("catalog", "input", List.of(), null);
        var output = new QueryLineageMetadata.Dataset("catalog", "output", List.of(), null);
        return new OwnedFact(owner, new QueryLineageFact(owner.namespace(), id, LineageEventType.COMPLETE,
                timestamp, null, null, new QueryLineageMetadata(List.of(input), List.of(output))));
    }
}
