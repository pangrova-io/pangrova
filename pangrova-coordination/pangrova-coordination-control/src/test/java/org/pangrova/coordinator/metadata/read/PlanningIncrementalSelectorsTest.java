package org.pangrova.coordinator.metadata.read;

import org.pangrova.planner.incrementalquery.PlanningIncrementalSelectors;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.connector.api.metadata.table.SnapshotRange;

/** Trusted incremental-range selectors derived from a proven change set. */
class PlanningIncrementalSelectorsTest {

    @Test
    void trustedRangesBindWhileClientSelectorsAreStripped() {
        var context = new QuerySession("query", Map.of(
                "catalog", "cat",
                "pangrova.source_incremental.cat.db.forged", "1:9"), null, "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withSourceIncrementalRanges(Map.of(
                        PlanningSnapshotSelectors.tableKey("cat", "db", "orders"),
                        new SnapshotRange(7, 9)));

        var session = SessionContextConverter.toConnectorSession(context);

        assertThat(PlanningSnapshotSelectors.range(session, "cat", "db", "orders"))
                .contains(new SnapshotRange(7, 9));
        assertThat(session.getProperties())
                .doesNotContainKey("pangrova.source_incremental.cat.db.forged");
    }

    @Test
    void rangeLookupIsCaseNormalizedAndKeepsLiteralDotsDistinct() {
        var session = SessionContextConverter.toConnectorSession(new QuerySession(
                "query", Map.of(), null, "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()));
        var selected = PlanningIncrementalSelectors.bind(session, Map.of(
                PlanningSnapshotSelectors.tableKey("Cat", "A.B", "Rows"),
                new SnapshotRange(2, 5),
                PlanningSnapshotSelectors.tableKey("Cat", "A", "B.Rows"),
                new SnapshotRange(3, 6)));

        assertThat(PlanningSnapshotSelectors.range(selected, "cat", "a.b", "rows"))
                .contains(new SnapshotRange(2, 5));
        assertThat(PlanningSnapshotSelectors.range(selected, "cat", "a", "b.rows"))
                .contains(new SnapshotRange(3, 6));
        assertThat(PlanningSnapshotSelectors.range(selected, "cat", "a", "rows")).isEmpty();
    }

    @Test
    void replacingRangesDoesNotCarryAnEarlierRangeForward() {
        var session = SessionContextConverter.toConnectorSession(new QuerySession(
                "query", Map.of(), null, "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()));
        var selected = PlanningIncrementalSelectors.bind(session, Map.of(
                PlanningSnapshotSelectors.tableKey("cat", "db", "first"), new SnapshotRange(1, 2)));
        var replaced = PlanningIncrementalSelectors.bind(selected, Map.of(
                PlanningSnapshotSelectors.tableKey("cat", "db", "second"), new SnapshotRange(3, 4)));

        assertThat(PlanningSnapshotSelectors.range(replaced, "cat", "db", "first")).isEmpty();
        assertThat(PlanningSnapshotSelectors.range(replaced, "cat", "db", "second"))
                .contains(new SnapshotRange(3, 4));
    }

    @Test
    void exactSnapshotsAndRangesForDifferentSourcesCoexist() {
        var context = new QuerySession("query", Map.of("catalog", "cat"), null, "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withSourceSnapshots(Map.of(
                        PlanningSnapshotSelectors.tableKey("cat", "db", "customers"), 11L))
                .withSourceIncrementalRanges(Map.of(
                        PlanningSnapshotSelectors.tableKey("cat", "db", "orders"),
                        new SnapshotRange(7, 9)));

        var session = SessionContextConverter.toConnectorSession(context);

        assertThat(PlanningSnapshotSelectors.snapshot(session, "cat", "db", "customers"))
                .hasValue(11);
        assertThat(PlanningSnapshotSelectors.range(session, "cat", "db", "orders"))
                .contains(new SnapshotRange(7, 9));
    }

    @Test
    void oneSourceCannotBindBothAnExactSnapshotAndARange() {
        String key = PlanningSnapshotSelectors.tableKey("cat", "db", "orders");

        assertThatThrownBy(() -> new QuerySession(
                "query", Map.of(), null, "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withSourceSnapshots(Map.of(key, 7L))
                .withSourceIncrementalRanges(Map.of(key, new SnapshotRange(7, 9))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("both");
    }

    @Test
    void conflictingAndPrefixedKeysAreRejectedBeforeBinding() {
        var session = SessionContextConverter.toConnectorSession(new QuerySession(
                "query", Map.of(), null, "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()));

        assertThatThrownBy(() -> PlanningIncrementalSelectors.bind(session, Map.of(
                "CAT.db.rows", new SnapshotRange(2, 4), "cat.DB.rows", new SnapshotRange(4, 6))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Conflicting incremental ranges");
        assertThatThrownBy(() -> PlanningIncrementalSelectors.bind(session, Map.of(
                "PANGROVA.SOURCE_INCREMENTAL.cat.db.rows", new SnapshotRange(2, 4))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("unqualified table key");
        assertThatThrownBy(() -> PlanningIncrementalSelectors.bind(session, Map.of(
                PlanningIncrementalSelectors.PROPERTY_PREFIX
                        + PlanningSnapshotSelectors.tableKey("cat", "db", "orders"),
                new SnapshotRange(7, 9))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unqualified table key");
    }

    @Test
    void invalidRangesAreRejectedBeforeBinding() {
        var session = SessionContextConverter.toConnectorSession(new QuerySession(
                "query", Map.of(), null, "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()));

        assertThatThrownBy(() -> PlanningIncrementalSelectors.bind(session, Map.of(" ", new SnapshotRange(1, 2))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid");
        assertThat(SnapshotRange.parse(new SnapshotRange(2, 2).encode())).isEqualTo(new SnapshotRange(2, 2));
        assertThatThrownBy(() -> new SnapshotRange(0, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("positive");
        assertThatThrownBy(() -> SnapshotRange.parse("1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("from:to");
    }
}
