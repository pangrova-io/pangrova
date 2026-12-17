package org.pangrova.coordinator.query.execution.phase;

import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;

import org.junit.jupiter.api.Test;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.analysis.MetadataTableQuery;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.metadata.MetadataTableListing;

import static org.assertj.core.api.Assertions.assertThat;

class ShowMetadataQueryExpanderTest {
    private final AntlrSqlParser parser = new AntlrSqlParser();

    @Test
    void existingShowKindsResolveTheirNativeListingIntent() {
        for (var kind : List.of(MetadataTableKind.SNAPSHOTS, MetadataTableKind.FILES, MetadataTableKind.MANIFESTS,
                MetadataTableKind.PARTITIONS)) {
            var query = ShowMetadataQueryExpander.expand(parser.parse("SHOW " + kind + " FROM lake.db.orders"),
                    (parts, requested) -> {
                        assertThat(requested).isEqualTo(kind);
                        return new MetadataTableQuery(parts, new MetadataTableListing(requested));
                    });
            assertThat(query.baseTable()).containsExactly("lake", "db", "orders");
        }
    }

    @Test
    void referenceKindsUseConnectorMappingWithoutChangingTheName() {
        for (var kind : List.of(MetadataTableKind.TAGS, MetadataTableKind.BRANCHES)) {
            var query = ShowMetadataQueryExpander.expand(
                    parser.parse("SHOW " + kind + " FROM lake.db.\"Orders.中文\"\"; select\""),
                    (parts, requested) -> {
                        assertThat(requested).isEqualTo(kind);
                        return new MetadataTableQuery(parts, new MetadataTableListing(
                                MetadataTableKind.REFS,
                                Map.of("type", kind == MetadataTableKind.TAGS ? "TAG" : "BRANCH")));
                    });
            assertThat(query.baseTable()).containsExactly("lake", "db", "Orders.中文\"; select");
            assertThat(query.listing().source()).isEqualTo(MetadataTableKind.REFS);
        }
    }

    @Test
    void ordinaryQueriesDoNotAcquireMetadataSemantics() {
        assertThat(ShowMetadataQueryExpander.expand(parser.parse("SELECT 1"), (parts, kind) -> {
            throw new AssertionError("Ordinary query must not resolve a listing");
        })).isNull();
    }

    @Test
    void contextCopiesPreserveTheTypedReadAndAuditSql() {
        String sql = "SHOW TAGS FROM lake.db.orders";
        var session = new QuerySession("listing", Map.of(), null, "tenant", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var query = new MetadataTableQuery(List.of("lake", "db", "orders"),
                new MetadataTableListing(MetadataTableKind.REFS, Map.of("type", "TAG")));
        var compiler = new org.pangrova.planner.analysis.SqlCompiler();
        var plan = compiler.compileToPlannedQuery("SELECT 1 AS name");
        var observation = new PolicySnapshot(Optional.of("name IS NOT NULL"), Map.of("name", Optional.empty()));
        var policies = new HashMap<>(Map.of("lake.db.orders", observation));
        var context = QueryExecutionContext.initial(new QueryStateMachine(), sql, session, compiler)
                .withMetadataQuery(query).withCompilation(compiler, plan, List.of("name"), null, Map.of(), policies);
        policies.clear();
        assertThat(context.observedPolicies()).containsExactlyEntriesOf(Map.of("lake.db.orders", observation));
        assertThat(context.metadataQuery()).isSameAs(query);
        assertThat(context.sql()).isEqualTo(sql);
        assertThat(context.originalSql()).isEqualTo(sql);
    }
}
