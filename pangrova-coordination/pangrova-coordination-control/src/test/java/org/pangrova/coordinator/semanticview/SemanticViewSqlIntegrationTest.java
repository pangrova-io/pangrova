/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.coordinator.semanticview;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.query.api.audit.QueryAuditAttribution;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.coordinator.query.execution.dispatch.task.semanticview.CreateSemanticViewTask;
import org.pangrova.coordinator.query.execution.dispatch.task.semanticview.PublishSemanticViewTask;
import org.pangrova.coordinator.query.execution.dispatch.task.semanticview.ShowSemanticViewsTask;
import org.pangrova.query.statement.StatementClassifier;
import org.pangrova.semantic.api.identity.SemanticViewId;
import org.pangrova.semantic.version.SemanticViewService;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.semantic.api.version.SemanticViewOperations;
import org.pangrova.semantic.api.publication.SemanticViewPublication;
import org.pangrova.semantic.api.version.SemanticViewStore;
import org.pangrova.semantic.api.version.SemanticViewVersion;
import org.pangrova.semantic.api.version.SemanticViewVersionStatus;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.CreateSemanticViewStatement;
import org.pangrova.parser.api.ast.statement.PublishSemanticViewStatement;
import org.pangrova.parser.api.ast.statement.ShowSemanticViewsStatement;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.testing.testkit.security.mask.EmptyColumnMaskStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.pangrova.coordinator.result.CoordinatorResultTestAccess.withControlResult;
import static org.pangrova.coordinator.testinfra.CoordinatorRoleFixtures.mappedRoles;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SemanticViewSqlIntegrationTest {

    private static final String TENANT = "tenant-a";
    private static final SemanticViewId VIEW =
            new SemanticViewId(TENANT, "lake", "sales", "revenue");
    private static final UserIdentity USER = new UserIdentity(
            "semantic-owner", Set.of("semantic-admin"), Map.of(), Instant.EPOCH);

    private final DispatchStore store = new DispatchStore();
    private QuerySession session;

    @BeforeEach
    void setUp() {
        session = new QuerySession(
                "semantic-query", Map.of("catalog", "lake", "schema", "sales"),
                USER, TENANT, java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    @Test
    void showPreservesEmptyAndNullFirstArrowTypes() {
        var completed = new AtomicReference<StatementResult>();
        var dispatcher = dispatcher(fullAccess(), completed);
        dispatch(dispatcher, "SHOW SEMANTIC VIEWS", "empty", session);
        withControlResult(completed.get(), root -> {
            assertThat(root.getRowCount()).isZero();
            assertThat(root.getVector("version")).isInstanceOf(BigIntVector.class);
            assertThat(root.getVector("active")).isInstanceOf(BitVector.class);
            assertThat(root.getVector("active_version")).isInstanceOf(BigIntVector.class);
            assertThat(root.getVector("publication_epoch")).isInstanceOf(BigIntVector.class);
        });

        long version = 9_007_199_254_740_993L;
        dispatch(dispatcher, createSql(version, false, "gross_revenue"), "create", session);
        dispatch(dispatcher, "SHOW SEMANTIC VIEWS", "unpublished", session);
        var unpublished = completed.get().rows().get(0);
        dispatch(dispatcher, "ALTER SEMANTIC VIEW revenue PUBLISH VERSION " + version, "publish", session);
        dispatch(dispatcher, "SHOW SEMANTIC VIEWS", "published", session);
        var published = completed.get();
        var mixed = new StatementResult(List.of(unpublished, published.rows().get(0)),
                published.columnNames(), null, published.category(), published.columnTypes());
        withControlResult(mixed, root -> {
            assertThat(root.getRowCount()).isEqualTo(2);
            assertThat(root.getVector("active").getObject(0)).isEqualTo(false);
            assertThat(root.getVector("active").getObject(1)).isEqualTo(true);
            assertThat(root.getVector("active_version").isNull(0)).isTrue();
            assertThat(root.getVector("active_version").getObject(1)).isEqualTo(version);
            assertThat(root.getVector("publication_epoch").getObject(0)).isEqualTo(0L);
            assertThat(root.getVector("publication_epoch").getObject(1)).isEqualTo(1L);
        });
    }

    @Test
    void sqlEntryCreatesPublishesAndShowsTypedRowsThroughDispatcher() {
        AtomicReference<StatementResult> completed = new AtomicReference<>();
        StatementDispatcher dispatcher = dispatcher(fullAccess(), completed);

        dispatch(dispatcher, createSql(1, false, "gross_revenue"),
                "q-create", session);
        dispatch(dispatcher, createSql(1, true, "gross_revenue"),
                "q-create-idempotent", session);
        dispatch(dispatcher, "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 1",
                "q-publish-initial", session);
        dispatch(dispatcher, createSql(2, false, "net_revenue"),
                "q-create-v2", session);
        dispatch(dispatcher, "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 2 EXPECTING EPOCH 1",
                "q-publish-v2", session);
        dispatch(dispatcher, "SHOW SEMANTIC VIEWS FROM lake.sales",
                "q-show", session);

        assertThat(store.versions.getOrDefault(VIEW, new TreeMap<>())).hasSize(2);
        assertThat(store.publications.get(VIEW))
                .satisfies(publication -> {
                    assertThat(publication.activeVersion()).isEqualTo(2);
                    assertThat(publication.publicationEpoch()).isEqualTo(2);
                });
        assertThat(completed.get().columnNames()).containsExactly(
                "catalog_name", "schema_name", "view_name", "version", "active",
                "active_version", "publication_epoch", "validation_state", "owner", "created_at");
        assertThat(completed.get().rows()).hasSize(2);
        assertThat(completed.get().rows().get(0).getString("view_name"))
                .isEqualTo("revenue");
        assertThat(completed.get().rows().get(0).getBoolean("active")).isTrue();
        assertThat(completed.get().rows().get(0).getLong("active_version")).isEqualTo(2);
    }

    @Test
    void firstPublicationRequiresAnAbsentPointerAndStartsAtEpochOne() {
        var completed = new AtomicReference<StatementResult>();
        var dispatcher = dispatcher(fullAccess(), completed);
        dispatch(dispatcher, createSql(7, false, "gross_revenue"), "q-create-7", session);
        String publish = "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 7";

        assertThatThrownBy(() -> dispatch(dispatcher, publish + " EXPECTING EPOCH 1", "q-no-head", session))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.METADATA_STALE_EPOCH));
        dispatch(dispatcher, "SHOW SEMANTIC VIEWS", "q-unpublished", session);
        assertThat(completed.get().rows()).singleElement().satisfies(row -> {
            assertThat(row.getLong("version")).isEqualTo(7L);
            assertThat(row.getBoolean("active")).isFalse();
            assertThat(row.getLong("active_version")).isNull();
            assertThat(row.getLong("publication_epoch")).isZero();
        });

        dispatch(dispatcher, publish, "q-initial", session);
        assertThat(completed.get().rows()).singleElement().satisfies(row -> {
            assertThat(row.getLong("active_version")).isEqualTo(7L);
            assertThat(row.getLong("publication_epoch")).isEqualTo(1L);
        });
        assertThatThrownBy(() -> dispatch(dispatcher, publish, "q-unfenced", session))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.METADATA_STALE_EPOCH));
        dispatch(dispatcher, "SHOW SEMANTIC VIEWS", "q-published", session);
        assertThat(completed.get().rows()).singleElement().satisfies(row -> {
            assertThat(row.getBoolean("active")).isTrue();
            assertThat(row.getLong("active_version")).isEqualTo(7L);
            assertThat(row.getLong("publication_epoch")).isEqualTo(1L);
        });
    }

    @Test
    void ifNotExistsRejectsDifferentContentAndPublishRejectsStaleFence() {
        StatementDispatcher dispatcher = dispatcher(fullAccess(), new AtomicReference<>());
        dispatch(dispatcher, createSql(1, false, "gross_revenue"),
                "q-create", session);
        dispatch(dispatcher, "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 1",
                "q-publish", session);
        dispatch(dispatcher, createSql(2, false, "net_revenue"),
                "q-create-v2", session);
        dispatch(dispatcher, "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 2 EXPECTING EPOCH 1",
                "q-publish-v2", session);
        dispatch(dispatcher, "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 1 EXPECTING EPOCH 2",
                "q-publish-v1-again", session);

        assertThatThrownBy(() -> dispatch(dispatcher, createSql(1, true, "changed"), "q-conflict", session))
                .isInstanceOf(PangrovaException.class)
                .satisfies(failure -> assertThat(((PangrovaException) failure).getErrorCode())
                        .isEqualTo(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE));
        assertThatThrownBy(() -> dispatch(dispatcher, "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 2 EXPECTING EPOCH 1",
                "q-stale", session))
                .isInstanceOf(PangrovaException.class)
                .satisfies(failure -> assertThat(((PangrovaException) failure).getErrorCode())
                        .isEqualTo(PangrovaErrorCode.METADATA_STALE_EPOCH));

        // Rebuild the statement service and dispatcher. Real restart coverage runs on the dedicated QUERY host.
        var completed = new AtomicReference<StatementResult>();
        var reopened = dispatcher(fullAccess(), completed);
        dispatch(reopened, "SHOW SEMANTIC VIEWS", "q-reopened", session);
        var rows = completed.get().rows();
        assertThat(rows).extracting(row -> row.getLong("version")).containsExactly(2L, 1L);
        assertThat(rows).allSatisfy(row -> {
            assertThat(row.getLong("active_version")).isEqualTo(1L);
            assertThat(row.getLong("publication_epoch")).isEqualTo(3L);
            assertThat(row.getBoolean("active")).isEqualTo(row.getLong("version") == 1L);
        });

        long epoch = rows.get(0).getLong("publication_epoch");
        dispatch(reopened, "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 2 EXPECTING EPOCH " + epoch,
                "q-republish", session);
        assertThat(completed.get().rows()).singleElement().satisfies(row -> {
            assertThat(row.getLong("active_version")).isEqualTo(2L);
            assertThat(row.getLong("publication_epoch")).isEqualTo(4L);
        });
    }

    @Test
    void authorizationIsFailClosedBeforeAnyMetadataIsPublished() {
        AccessControl createOnly = rbac(List.of(
                PrivilegeGrant.of("semantic-admin", Privilege.CREATE_TABLE,
                        "TABLE", "lake", "sales", "revenue", null)));
        StatementDispatcher deniedDispatcher = dispatcher(createOnly, new AtomicReference<>());

        assertThatThrownBy(() -> dispatch(deniedDispatcher, createSql(1, false, "gross_revenue"), "q-denied", session))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(store.versions.getOrDefault(VIEW, new TreeMap<>())).isEmpty();

        var statement = new CreateSemanticViewStatement(
                Identifier.of("revenue"), 1, false, definition("gross_revenue"));
        var matching = session.withQueryId("q-no-access-control");
        assertThatThrownBy(() -> new CreateSemanticViewTask(context -> new SemanticViewService(store, null))
                .execute(statement, new StatementExecutionContext(null, matching.queryId(), matching)))
                .isInstanceOf(PangrovaException.class)
                .satisfies(failure -> assertThat(((PangrovaException) failure).getErrorCode())
                        .isEqualTo(PangrovaErrorCode.ACCESS_DENIED));
        var missingTenant = session.withQueryId("q-missing-tenant").withTenantId(null);
        var task = new CreateSemanticViewTask(context -> {
            throw new AssertionError("An unauthenticated statement must not select an authority");
        });
        assertThatThrownBy(() -> task.execute(statement,
                new StatementExecutionContext(null, missingTenant.queryId(), missingTenant)))
                .isInstanceOf(PangrovaException.class)
                .satisfies(failure -> assertThat(((PangrovaException) failure).getErrorCode())
                        .isEqualTo(PangrovaErrorCode.ACCESS_DENIED));
    }

    @Test
    void publicationRechecksCurrentSourceAccessBeforeAdvancingEpoch() {
        var policy = new AtomicReference<>(fullAccess());
        var authorized = dispatcher(policy.get(), new AtomicReference<>(),
                context -> new SemanticViewService(store, policy.get()));
        dispatch(authorized, createSql(1, false, "gross_revenue"), "q-v1", session);
        dispatch(authorized, "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 1", "q-publish", session);
        dispatch(authorized, createSql(2, false, "net_revenue"), "q-v2", session);

        AccessControl alterViewOnly = rbac(List.of(
                PrivilegeGrant.of("semantic-admin", Privilege.ALTER,
                        "TABLE", "lake", "sales", "revenue", null)));
        policy.set(alterViewOnly);
        assertThatThrownBy(() -> dispatch(authorized,
                "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 2 EXPECTING EPOCH 1", "q-denied", session))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        var unchanged = store.publications.get(VIEW);
        assertThat(unchanged.activeVersion()).isEqualTo(1);
        assertThat(unchanged.publicationEpoch()).isEqualTo(1);
    }

    @Test
    void tenantAndSessionNamespaceAreEnforcedForShow() {
        var completed = new AtomicReference<StatementResult>();
        var selections = new ArrayList<QueryAuditAttribution>();
        var policy = fullAccess();
        var dispatcher = dispatcher(policy, completed, context -> {
            assertThat(context.queryId()).isEqualTo(context.session().queryId());
            selections.add(context.auditAttribution());
            return new SemanticViewService(store, policy);
        });
        var other = new UserIdentity("other-owner", USER.groups(), Map.of(), Instant.EPOCH);
        var otherTenant = session.withTenantId("tenant-b").withUserIdentity(other);
        dispatch(dispatcher, createSql(1, false, "gross_revenue"), "q-create", session);
        dispatch(dispatcher, "SHOW SEMANTIC VIEWS", "q-other", session.withTenantId("tenant-b"));
        assertThat(completed.get().rows()).isEmpty();
        dispatch(dispatcher, createSql(1, false, "net_revenue"), "q-other-create", otherTenant);
        dispatch(dispatcher, "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 1", "q-other-publish", otherTenant);
        dispatch(dispatcher, "SHOW SEMANTIC VIEWS", "q-other-active", otherTenant);
        assertThat(completed.get().rows()).singleElement().satisfies(row -> {
            assertThat(row.getString("owner")).isEqualTo(other.principal());
            assertThat(row.getBoolean("active")).isTrue();
        });
        dispatch(dispatcher, "SHOW SEMANTIC VIEWS FROM lake.sales", "q-visible", session);
        assertThat(completed.get().rows()).singleElement().satisfies(row -> {
            assertThat(row.getString("owner")).isEqualTo(USER.principal());
            assertThat(row.getBoolean("active")).isFalse();
        });
        assertThat(selections).containsExactly(
                new QueryAuditAttribution("q-create", USER.principal(), TENANT),
                new QueryAuditAttribution("q-other", USER.principal(), "tenant-b"),
                new QueryAuditAttribution("q-other-create", other.principal(), "tenant-b"),
                new QueryAuditAttribution("q-other-publish", other.principal(), "tenant-b"),
                new QueryAuditAttribution("q-other-active", other.principal(), "tenant-b"),
                new QueryAuditAttribution("q-visible", USER.principal(), TENANT));
    }

    @Test
    void foreignQueryCannotWriteUnderAnUnrelatedSession() {
        var dispatcher = dispatcher(fullAccess(), new AtomicReference<>());
        Statement create = new SqlCompiler().parseToAst(createSql(1, false, "gross_revenue"));
        assertThatThrownBy(() -> dispatcher.tryDispatch(null, create, "q-foreign", session))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.ACCESS_DENIED));
        var rejecting = dispatcher(fullAccess(), new AtomicReference<>(), context -> {
            throw new AssertionError("A foreign query must not select an authority");
        });
        for (String sql : List.of(createSql(1, false, "gross_revenue"),
                "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 1", "SHOW SEMANTIC VIEWS")) {
            var ast = new SqlCompiler().parseToAst(sql);
            assertThatThrownBy(() -> rejecting.tryDispatch(null, ast, "q-foreign", session))
                    .isInstanceOfSatisfying(PangrovaException.class, failure ->
                            assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.ACCESS_DENIED));
            assertThatThrownBy(() -> rejecting.tryDispatch(null, ast, " ", session.withQueryId(" ")))
                    .isInstanceOfSatisfying(PangrovaException.class, failure ->
                            assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.ACCESS_DENIED));
        }
        assertThat(store.versions.getOrDefault(VIEW, new TreeMap<>())).isEmpty();
    }

    @Test
    void semanticViewMutationIsLeaderRoutedAndAudited() {
        SqlCompiler compiler = new SqlCompiler();
        Statement create = compiler.parseToAst(createSql(1, false, "gross_revenue"));
        Statement publish = compiler.parseToAst(
                "ALTER SEMANTIC VIEW revenue PUBLISH VERSION 1");
        Statement show = compiler.parseToAst("SHOW SEMANTIC VIEWS");

        assertThat(StatementClassifier.requiresLeaderRouting(create)).isTrue();
        assertThat(StatementClassifier.requiresLeaderRouting(publish)).isTrue();
        assertThat(StatementClassifier.requiresDdlAudit(create)).isTrue();
        assertThat(StatementClassifier.requiresDdlAudit(publish)).isTrue();
        assertThat(StatementClassifier.requiresLeaderRouting(show)).isFalse();
        assertThat(StatementClassifier.isShow(show)).isTrue();
    }

    private static void dispatch(
            StatementDispatcher dispatcher, String sql, String queryId, QuerySession session) {
        dispatcher.tryDispatch(null, new SqlCompiler().parseToAst(sql), queryId, session.withQueryId(queryId));
    }

    private StatementDispatcher dispatcher(
            AccessControl accessControl,
            AtomicReference<StatementResult> completed) {
        return dispatcher(accessControl, completed, context -> new SemanticViewService(store, accessControl));
    }

    private static StatementDispatcher dispatcher(
            AccessControl accessControl,
            AtomicReference<StatementResult> completed,
            Function<StatementExecutionContext, SemanticViewOperations> serviceForStatement) {
        var tasks = new HashMap<Class<? extends Statement>, MetadataTask<?>>();
        tasks.put(CreateSemanticViewStatement.class, new CreateSemanticViewTask(serviceForStatement));
        tasks.put(PublishSemanticViewStatement.class, new PublishSemanticViewTask(serviceForStatement));
        tasks.put(ShowSemanticViewsStatement.class, new ShowSemanticViewsTask(serviceForStatement));
        var factory = new MetadataExecutionFactory(tasks);
        var context = new StatementDispatcherContext(
                null, List.of(factory),
                List.of(event -> completed.set(event.result())), accessControl);
        return new StatementDispatcher(context);
    }

    private static AccessControl fullAccess() {
        return rbac(List.of(PrivilegeGrant.of(
                "semantic-admin", Privilege.ALL, "SCHEMA",
                "lake", "sales", null, null)));
    }

    private static AccessControl rbac(List<PrivilegeGrant> grants) {
        return new DynamicRbacAccessControl(
                new StaticGrantStore(grants),
                mappedRoles(java.util.Map.ofEntries(java.util.Map.entry("semantic-admin", "semantic-admin"))),
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore()));
    }

    private static String createSql(long version, boolean ifNotExists, String measure) {
        return "CREATE SEMANTIC VIEW " + (ifNotExists ? "IF NOT EXISTS " : "")
                + "revenue VERSION " + version + " AS '" + definition(measure) + "'";
    }

    private static String definition(String measure) {
        return "{\"logicalTables\":[{\"name\":\"orders\","
                + "\"source\":\"lake.sales.orders\"}],\"measures\":[{"
                + "\"name\":\"" + measure + "\",\"expression\":\"SUM(amount)\"}]}";
    }

    /** Records the dispatcher SPI calls. Durable CAS and restart checks use the real Rust service. */
    private static final class DispatchStore implements SemanticViewStore {
        private final Map<SemanticViewId, TreeMap<Long, SemanticViewVersion>> versions = new HashMap<>();
        private final Map<SemanticViewId, SemanticViewPublication> publications = new HashMap<>();

        @Override
        public SemanticViewVersion createVersion(SemanticViewVersion version, boolean ifNotExists) {
            var previous = versions.computeIfAbsent(version.id(), ignored -> new TreeMap<>())
                    .putIfAbsent(version.version(), version);
            assertThat(previous).as("Duplicate CREATE must be resolved by the statement service").isNull();
            return version;
        }

        @Override
        public Optional<SemanticViewVersion> findVersion(SemanticViewId id, long version, Purpose purpose) {
            return Optional.ofNullable(versions.getOrDefault(id, new TreeMap<>()).get(version));
        }

        @Override
        public List<SemanticViewVersionStatus> listVersionStatuses(
                String tenantId, String catalogName, String schemaName, int limit) {
            var id = new SemanticViewId(tenantId, catalogName, schemaName, VIEW.viewName());
            var pointer = publications.get(id);
            return versions.getOrDefault(id, new TreeMap<>()).descendingMap().values().stream()
                    .limit(limit)
                    .map(version -> new SemanticViewVersionStatus(id, version.version(), version.ownerPrincipal(),
                            version.validationState(), version.createdAt(),
                            pointer == null ? OptionalLong.empty() : OptionalLong.of(pointer.activeVersion()),
                            pointer == null ? 0 : pointer.publicationEpoch()))
                    .toList();
        }

        @Override
        public Optional<SemanticViewPublication> publishVersion(
                SemanticViewVersion target, OptionalLong expectedEpoch, String principal, Instant at) {
            var previous = Optional.ofNullable(publications.get(target.id()));
            var observed = previous.stream().mapToLong(SemanticViewPublication::publicationEpoch).findFirst();
            if (!observed.equals(expectedEpoch)) {
                return Optional.empty();
            }
            var published = new SemanticViewPublication(
                    target.id(), target.version(), observed.orElse(0) + 1, principal, at);
            publications.put(target.id(), published);
            return Optional.of(published);
        }
    }
}
