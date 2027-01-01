package org.pangrova.query.api.session;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.observability.api.tracing.ExecutionTraceContext;
import org.pangrova.observability.api.tracing.Scope;
import org.pangrova.security.api.identity.UserIdentity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QuerySessionTest {
    private final ExecutionTraceContext trace = new UnactivatedTrace();

    @Test
    void copiesPreserveBorrowedAuthorityAndEveryTrustedSelectorWithoutActivatingOrClosing() {
        var authority = new UnusedAuthority("query");
        var actor = new UserIdentity("actor", Set.of(), Map.of(), Instant.EPOCH);
        var original = new QuerySession("query", Map.of("catalog", "catalog"), actor, "unresolved",
                Optional.of(authority), trace, new QuerySession.SourceSelection(Map.of("catalog.schema.exact", 17L), java.util.Map.of(), java.util.Map.of()),
                Map.of("catalog.schema.delta", new SnapshotRange(29, 23)), true, OptionalLong.of(19L),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var copy = original.withTenantId("resolved").withSessionProperties(Map.of("schema", "schema"))
                .withUserIdentity(actor).withQueryAuthority(authority).withTraceContext(trace);
        assertThat(copy.queryAuthority()).containsSame(authority);
        assertThat(copy.traceContext()).isSameAs(trace);
        assertThat(copy.tenantId()).isEqualTo("resolved");
        assertThat(copy.publicationRevision()).isEmpty();
        assertThat(original.withSessionProperties(Map.of()).withTenantId("unresolved").publicationRevision())
                .hasValue(19L);
        assertThat(copy.queryId()).isEqualTo(original.queryId());
        assertThat(copy.sourceSnapshots()).isEqualTo(original.sourceSnapshots());
        assertThat(copy.sourceIncrementalRanges()).isEqualTo(original.sourceIncrementalRanges());
        assertThat(copy.internalMaterializationExecution()).isTrue();
        assertThat(copy.userIdentity()).isSameAs(actor);
        assertThat(original.tenantId()).isEqualTo("unresolved");
        assertThat(original.sessionProperties()).containsOnlyKeys("catalog");
    }

    @Test
    void foregroundFileAuthorityCannotBeReboundAsMaintenanceOrAnotherStatement() {
        record File(String queryId, String tenantId, String principal) implements QuerySession.RetainedFileAuthority {}
        var actor = new UserIdentity("actor", Set.of(), Map.of(), Instant.EPOCH);
        var session = new QuerySession("query", Map.of(), actor, "tenant", Optional.empty(), trace,
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        var grant = new File("query", "tenant", actor.principal());
        var selected = session.withRetainedFileAuthority(grant).withQueryAuthority(new UnusedAuthority("query"));
        assertThat(selected.retainedFileAuthority().orElseThrow()).isSameAs(grant);
        assertThat(selected.originalStatementAuthority().orElseThrow()).isSameAs(grant);
        assertThat(selected.sqlSessionAdmission()).isEmpty();
        assertThat(selected.maintenanceStatementAuthority()).isEmpty();
        assertThatThrownBy(() -> session.withMaintenanceStatementAuthority(grant))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> selected.withRetainedFileAuthority(grant)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> session.withRetainedFileAuthority(new File("query", "other", actor.principal())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void journalAdmissionPreservesTheExactIdentity() throws Exception {
        var actor = new UserIdentity("alice\"\\team", Set.of(), Map.of(), Instant.EPOCH);
        var session = new QuerySession("query\"1", Map.of("schema", "private"), actor, null,
                Optional.empty(), trace,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());

        String payload = JournalSessionPayload.encode(session);
        var json = CanonicalJsonMapper.readTree(payload);
        assertThat(json.size()).isEqualTo(3);
        assertThat(json.path("queryId").textValue()).isEqualTo(session.queryId());
        assertThat(json.path("tenantId").textValue()).isEmpty();
        assertThat(JournalSessionPayload.admittedPrincipal(session.queryId(), payload))
                .contains(actor.principal());
        assertThat(JournalSessionPayload.admittedPrincipal("another-query", payload)).isEmpty();
    }

    @Test
    void journalRecoveryDoesNotCoerceMalformedOrNonTextIdentity() {
        assertThat(JournalSessionPayload.admittedPrincipal("query", "{broken")).isEmpty();
        assertThat(JournalSessionPayload.admittedPrincipal("query",
                "{\"queryId\":\"query\",\"principal\":42}")).isEmpty();
        assertThat(JournalSessionPayload.admittedPrincipal("query",
                "{\"queryId\":\"query\",\"principal\":\" \"}")).isEmpty();
    }

    @Test
    void authorityCannotBeReplacedOrReboundToAnotherQueryIdentity() {
        var authority = new UnusedAuthority("query");
        var session = new QuerySession("query", Map.of(), null, null, Optional.empty(), trace,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var admitted = session.withQueryAuthority(authority);
        assertThatThrownBy(() -> admitted.withQueryId("other")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> admitted.withQueryAuthority(new UnusedAuthority("query")))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> session.withQueryAuthority(new UnusedAuthority("other")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(session.withQueryId("other").traceContext()).isSameAs(trace);
    }

    @Test
    void mutableInputsAreFrozenAndExactAndIncrementalSelectionsCannotOverlap() {
        var snapshots = new HashMap<>(Map.of("table", 42L));
        var props = new HashMap<>(Map.of("source_snapshots", "untrusted-client-text"));
        var session = new QuerySession("query", props, null, null, Optional.empty(), trace,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withSourceSnapshots(snapshots);
        snapshots.put("table", 99L);
        props.clear();
        assertThat(session.sourceSnapshots()).containsEntry("table", 42L);
        assertThat(session.sessionProperties()).containsKey("source_snapshots");
        assertThat(session.internalMaterializationExecution()).isFalse();
        assertThatThrownBy(() -> session.sourceSnapshots().put("other", 1L))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> session.withSourceIncrementalRanges(Map.of("table", new SnapshotRange(1, 2))))
                .isInstanceOf(IllegalArgumentException.class);
        var fromClientProperties = new QuerySession("client", session.sessionProperties(), null, null,
                Optional.empty(), trace,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        assertThat(fromClientProperties.sourceSnapshots()).isEmpty();
        assertThat(fromClientProperties.sourceIncrementalRanges()).isEmpty();
        assertThat(fromClientProperties.internalMaterializationExecution()).isFalse();
    }

    @Test
    void immutableSnapshotReadFenceBelongsOnlyToIssuedSelectorAndSurvivesCopies() {
        var session = new QuerySession("query", Map.of(), null, "tenant",
                Optional.of(new UnusedAuthority("query")), trace,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withSourceSnapshots(Map.of("lake.raw.source", 42L));
        var fence = new QuerySession.SnapshotReadFence("lake.raw.source", 42, "exact-source",
                "a".repeat(64), "b".repeat(64));
        var guarded = session.withSnapshotReadFence(fence);
        assertThat(guarded.withSessionProperties(Map.of("schema", "raw")).snapshotReadFence()).contains(fence);
        assertThat(guarded.withTraceContext(trace).snapshotReadFence()).contains(fence);
        assertThat(guarded.withPublicationRevision(java.util.OptionalLong.of(1)).snapshotReadFence()).contains(fence);
        assertThatThrownBy(() -> guarded.withTenantId("other")).hasMessageContaining("admitted tenant");
        assertThatThrownBy(guarded::withInternalMaterializationExecution).hasMessageContaining("issued source selectors");
        assertThatThrownBy(() -> guarded.withSourceSnapshots(Map.of("lake.raw.source", 43L)))
                .hasMessageContaining("issued source selectors");
        assertThatThrownBy(() -> new QuerySession("query", Map.of(), null, "tenant", Optional.empty(), trace,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withSourceSnapshots(Map.of("lake.raw.source", 42L)).withSnapshotReadFence(fence))
                .hasMessageContaining("issued source selectors");
    }

    @Test
    void retainedPlanRequiresEverySelectorAndScalarWireStaysCompatible() throws Exception {
        String sha = "a".repeat(64);
        var a = new QuerySession.RetainedReadSelection(17, "exact-a", sha);
        var b = new QuerySession.RetainedReadSelection(42, "exact-b", "b".repeat(64));
        var sources = new java.util.LinkedHashMap<String, QuerySession.RetainedReadSelection>();
        sources.put("cat.db.b", b);
        sources.put("cat.db.a", a);
        var fence = QuerySession.SnapshotReadFence.forSources(sources, sha);
        sources.clear();
        assertThat(fence.source()).isEqualTo("cat.db.a");
        assertThat(fence.sourceCount()).isEqualTo(2);
        assertThat(fence.requireSource("cat.db.b")).isEqualTo(b);
        assertThatThrownBy(() -> fence.requireSource("cat.db.extra")).hasMessageContaining("Unexpected");
        var session = new QuerySession("query", Map.of(), null, "tenant",
                Optional.of(new UnusedAuthority("query")), trace,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var guarded = session.withSourceSnapshots(Map.of("cat.db.b", 42L, "cat.db.a", 17L))
                .withSnapshotReadFence(fence);
        assertThatThrownBy(() -> guarded.withSourceSnapshots(Map.of("cat.db.a", 17L)))
                .hasMessageContaining("issued source selectors");
        assertThatThrownBy(() -> guarded.withSourceSnapshots(Map.of("cat.db.b", 17L, "cat.db.a", 42L)))
                .hasMessageContaining("issued source selectors");
        var scalar = new QuerySession.SnapshotReadFence("cat.db.a", 17, "exact-a", sha, sha);
        String oldJson = org.pangrova.common.json.CanonicalJsonMapper.writeValueAsString(scalar);
        assertThat(oldJson).doesNotContain("additionalSources");
        assertThat(org.pangrova.common.json.CanonicalJsonMapper.readValue(oldJson.getBytes(
                java.nio.charset.StandardCharsets.UTF_8), QuerySession.SnapshotReadFence.class)).isEqualTo(scalar);
        assertThat(org.pangrova.common.json.CanonicalJsonMapper.readValue(
                org.pangrova.common.json.CanonicalJsonMapper.writeValueAsBytes(fence),
                QuerySession.SnapshotReadFence.class)).isEqualTo(fence);
    }

    @Test
    void exactStagePermitSurvivesAdmissionAndCannotBecomeAnotherTrustedMode() {
        var importId = java.util.UUID.randomUUID();
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor("stage-import:" + importId,
                "coordinator", "owner", 1L, Instant.EPOCH, Instant.EPOCH.plusSeconds(30));
        var permit = new StageImportWritePermit(importId, "child", "a".repeat(64), "b".repeat(64),
                "c".repeat(64), anchor, "table-id", "lake", "raw", "table", "asset", "physical-id",
                "catalog-incarnation", 1L, 0L);
        var fresh = new QuerySession("child", Map.of(), null, "tenant", Optional.empty(), trace,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var child = fresh.withStageImportWrite(permit);
        var admitted = child.withQueryAuthority(new UnusedAuthority("child"))
                .withSessionProperties(Map.of("schema", "raw")).withTraceContext(trace)
                .withPublicationRevision(OptionalLong.of(1));
        assertThat(admitted.stageImportWrite()).contains(permit);
        assertThat(admitted.snapshotReadFence()).isEmpty();
        assertThatThrownBy(() -> child.withTenantId("other")).hasMessageContaining("admitted tenant");
        assertThatThrownBy(() -> child.withQueryId("other")).hasMessageContaining("exact query identity");
        assertThatThrownBy(child::withInternalMaterializationExecution).hasMessageContaining("exact query identity");
        assertThatThrownBy(() -> admitted.withSnapshotReadFence(new QuerySession.SnapshotReadFence(
                "lake.raw.table", 42, "exact", "a".repeat(64), "b".repeat(64))))
                .hasMessageContaining("exact query identity");
        assertThatThrownBy(() -> admitted.withStageImportWrite(permit)).hasMessageContaining("fresh internal child");
    }

    @Test
    void missingCorrelationCannotDiscoverAnImplicitProvider() {
        assertThatThrownBy(() -> new QuerySession("query", Map.of(), null, null, Optional.empty(), null,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("traceContext");
        assertThatThrownBy(() -> new QuerySession("query", Map.of(), null, null, null, trace,
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("queryAuthority");
    }

    private record UnusedAuthority(String queryId) implements ConnectorQueryAuthority {
        public boolean isClosed() { throw new AssertionError("Value copies must not inspect lifetime state"); }
        public void requireDrained() { throw new AssertionError("Value copies must not drain the owner"); }
        public ConnectorQueryOperation enterOperation() { throw new AssertionError("Value copies must not enter work"); }
    }

    private static final class UnactivatedTrace implements ExecutionTraceContext {
        public String traceId() { return "00000000000000000000000000000001"; }
        public String spanId() { return "0000000000000001"; }
        public int traceFlags() { return 0; }
        public String traceState() { return ""; }
        public Scope makeCurrent() { throw new AssertionError("Value copies must not activate a scope"); }
    }
}
