package org.pangrova.coordinator.query.execution;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.query.api.session.QuerySession;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real parser and trusted-session selector validation; no execution or ref-resolution stand-ins. */
class TimeTravelExtractorTest {
    private static final QuerySession SESSION = new QuerySession(
            "query", Map.of("catalog", "Catalog", "schema", "Schema"), null, "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
            new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
            java.util.Map.of(), false, java.util.OptionalLong.empty(),
            java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());

    @Test
    void sessionRouteUsesOnlyTheExactPhysicalTableAndExplicitVersionWins() {
        var routed = new QuerySession("query", Map.of("catalog", "Catalog", "schema", "Schema",
                "branch.routing.catalog.schema.rows", "dev"), null, "tenant", java.util.Optional.empty(),
                SESSION.traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var selected = TimeTravelExtractor.extract(
                "SELECT a.id FROM rows a JOIN other.schema.rows b ON a.id = b.id", routed,
                (catalog, schema, table, type, name) -> {
                    assertThat(type).isEqualTo("BRANCH");
                    assertThat(name).isEqualTo("dev");
                    return Optional.of(new TimeTravelExtractor.ResolvedReference(9,
                            new QualifiedTableName(catalog, schema, table), Optional.empty()));
                });
        assertThat(selected.snapshotOverrides()).containsExactlyEntriesOf(Map.of("catalog.schema.rows", 9L));
        assertThat(TimeTravelExtractor.extract("SELECT id FROM rows FOR VERSION AS OF 12", routed, null)
                .snapshotOverrides()).containsExactlyEntriesOf(Map.of("catalog.schema.rows", 12L));
        assertThat(TimeTravelExtractor.extract("WITH rows AS (SELECT 1 AS id) SELECT id FROM rows", routed, null)
                .snapshotOverrides()).isEmpty();
    }

    @Test
    void distinguishesExternalNamedReferencesFromExactNumericVersions() {
        var table = new QualifiedTableName("Catalog", "Schema", "rows");
        for (String selection : java.util.List.of("VERSION AS OF TAG 'pin'", "VERSION AS OF BRANCH 'work'")) {
            var parsed = org.pangrova.parser.syntax.TimeTravelSqlClauses.extract(
                    "SELECT id FROM Catalog.Schema.rows " + selection);
            assertThat(TimeTravelExtractor.hasNamedSelection(parsed.references().get(0).table(), table, SESSION))
                    .isTrue();
        }
        var exact = org.pangrova.parser.syntax.TimeTravelSqlClauses.extract(
                "SELECT id FROM Catalog.Schema.rows FOR VERSION AS OF 12");
        assertThat(TimeTravelExtractor.hasNamedSelection(exact.references().get(0).table(), table, SESSION)).isFalse();
    }

    @Test
    void repeatedNamedReferenceUsesOneSnapshotObservation() {
        var lookups = new AtomicInteger();
        var result = TimeTravelExtractor.extract("SELECT a.id FROM rows VERSION AS OF TAG 'pinned' a "
                + "JOIN Catalog.Schema.rows VERSION AS OF TAG 'pinned' b ON a.id = b.id", SESSION,
                (catalog, schema, table, type, name) -> Optional.of(new TimeTravelExtractor.ResolvedReference(
                        lookups.incrementAndGet(), new QualifiedTableName(catalog, schema, table), Optional.empty())));
        assertThat(lookups).hasValue(1);
        assertThat(result.snapshotOverrides()).containsExactlyEntriesOf(Map.of("catalog.schema.rows", 1L));
    }

    @Test
    void resolvesOneTwoAndThreePartNamesFromTheTrustedSession() {
        var selected = TimeTravelExtractor.extract("SELECT id FROM first FOR VERSION AS OF 2 "
                + "UNION ALL SELECT id FROM other.second FOR SYSTEM_VERSION AS OF 3 "
                + "UNION ALL SELECT id FROM named.db.third FOR VERSION AS OF 4", SESSION, null);
        assertThat(selected.snapshotOverrides()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "catalog.schema.first", 2L, "catalog.other.second", 3L, "named.db.third", 4L));
        assertThat(selected.strippedSql()).doesNotContain("FOR VERSION", "FOR SYSTEM_VERSION");
    }

    @Test
    void rejectsMissingDefaultsAndNonpositiveOrNonliteralSnapshots() {
        var noDefaults = new QuerySession("query", Map.of(), null, "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        assertThatThrownBy(() -> TimeTravelExtractor.extract("SELECT id FROM rows FOR VERSION AS OF 2", noDefaults, null))
                .hasMessageContaining("default catalog");
        assertThatThrownBy(() -> TimeTravelExtractor.extract("SELECT id FROM rows FOR VERSION AS OF 0", SESSION, null))
                .hasMessageContaining("positive");
        assertThatThrownBy(() -> TimeTravelExtractor.extract("SELECT id FROM rows FOR VERSION AS OF id", SESSION, null))
                .hasMessageContaining("integer snapshot");
    }

    @Test
    void rejectsConflictingVersionsAndCurrentHistoricalAliasesInsteadOfLastWins() {
        assertThatThrownBy(() -> TimeTravelExtractor.extract("SELECT a.id FROM rows FOR VERSION AS OF 2 a "
                + "JOIN rows FOR VERSION AS OF 3 b ON a.id = b.id", SESSION, null))
                .hasMessageContaining("per-relation read bindings");
        assertThatThrownBy(() -> TimeTravelExtractor.extract("SELECT a.id FROM rows FOR VERSION AS OF 2 a "
                + "JOIN Catalog.Schema.rows b ON a.id = b.id", SESSION, null))
                .hasMessageContaining("per-relation read bindings");
        assertThat(TimeTravelExtractor.extract("SELECT a.id FROM rows FOR VERSION AS OF 2 a "
                + "JOIN Catalog.Schema.rows FOR VERSION AS OF 2 b ON a.id = b.id", SESSION, null)
                .snapshotOverrides()).containsOnlyKeys("catalog.schema.rows");
    }

    @Test
    void logicalCteIsNotQualifiedAsAPhysicalTableAndScalarSourcesAreCollected() {
        var result = TimeTravelExtractor.extract("WITH rows AS (SELECT id FROM source FOR VERSION AS OF 2) "
                + "SELECT (SELECT id FROM other FOR VERSION AS OF 3) FROM rows", SESSION, null);
        assertThat(result.snapshotOverrides()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "catalog.schema.source", 2L, "catalog.schema.other", 3L));
        assertThatThrownBy(() -> TimeTravelExtractor.extract(
                "WITH rows AS (SELECT id FROM source) SELECT id FROM rows FOR VERSION AS OF 2", SESSION, null))
                .hasMessageContaining("logical CTE");
    }

    @Test
    void quotedLiteralDotsAreNotSplitOrCollidedWithQualification() {
        var result = TimeTravelExtractor.extract("SELECT id FROM Catalog.\"a.b\".rows FOR VERSION AS OF 2 "
                + "UNION ALL SELECT id FROM Catalog.a.\"b.rows\" FOR VERSION AS OF 3", SESSION, null);
        assertThat(result.snapshotOverrides()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "catalog.\"a.b\".rows", 2L, "catalog.a.\"b.rows\"", 3L));
    }

    @Test
    void metadataNamedReferenceRequiresTypedBaseProofBeforeAnyResolverCall() {
        var lookups = new AtomicInteger();
        assertThatThrownBy(() -> TimeTravelExtractor.extract(
                "SELECT file_path FROM rows$files VERSION AS OF TAG 'pinned'", SESSION,
                (catalog, schema, table, type, name) -> {
                    lookups.incrementAndGet();
                    return Optional.empty();
                })).hasMessageContaining("exact typed base-ref selection");
        assertThat(lookups).hasValue(0);
        assertThat(TimeTravelExtractor.extract(
                "SELECT file_path FROM rows$files FOR VERSION AS OF 1", SESSION, null)
                .snapshotOverrides()).containsExactlyEntriesOf(Map.of("catalog.schema.rows$files", 1L));
    }

    @Test
    void branchWithoutARealResolverAndMalformedSqlNeverBecomeCurrentReads() {
        assertThatThrownBy(() -> TimeTravelExtractor.extract(
                "SELECT id FROM rows VERSION AS OF BRANCH 'missing'", SESSION, null)).hasMessageContaining("ref resolver");
        assertThatThrownBy(() -> TimeTravelExtractor.extract(
                "SELECT id FROM rows FOR VERSION AS OF", SESSION, null)).isInstanceOf(org.pangrova.parser.api.exception.ParseException.class);
    }
}
