package org.pangrova.coordinator.feature;

import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.PinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.event.MetadataEventDispatcher;
import org.pangrova.metadata.schema.SchemaEvolutionValidator;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.parser.api.ast.statement.PublishTrainingDatasetStatement;
import org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real source-vector enrollment through the ordinary protected compiler, not a caller-authored relation. */
final class DatasetServerEnrollmentFixture {
    private static final Identifier VECTOR = Identifier.of("lake", "ml", "vector_enrollment");
    private static final String ROLE = "dataset-vector-enrollment";

    private DatasetServerEnrollmentFixture() {}

    static void verify(DataSource db, CatalogRegistry registry, QuerySession caller,
            DatasetRetainedSourceAuthorityIntegrationTest.Selected first,
            DatasetRetainedSourceAuthorityIntegrationTest.Selected second,
            String query, HadoopCatalog sdk) throws Exception {
        var roles = new JdbcRoleStore(db);
        roles.createRole(Role.of(ROLE));
        roles.grantRoleToUser(UserRoleAssignment.of(caller.userIdentity().principal(), ROLE));
        var grants = new JdbcGrantStore(db);
        grants.addGrant(PrivilegeGrant.of(ROLE, Privilege.ALL, "SCHEMA", "lake", "ml", null, null));
        grantSource(grants, first.source().id());
        var policies = new JdbcRowPolicyStore(db);
        var access = new DynamicRbacAccessControl(grants, roles,
                new RowLevelSecurityFilter(policies), new ColumnMaskingProcessor(new JdbcColumnMaskStore(db)));
        var expectedIntent = new AtomicReference<Intent>();
        var store = store(db, access, caller, expectedIntent);
        var catalog = new JdbcFeatureCatalogStore(db);
        var compiled = new AtomicReference<AuthorizedRelation>();
        var compileCount = new AtomicInteger();
        try (var cache = new TieredMetadataCache();
                var events = new MetadataEventDispatcher();
                var transport = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(),
                        org.pangrova.testing.testkit.constants.TestObservability.TRACING)) {
            var metadata = new CatalogMetadata(registry, cache, events, new SchemaEvolutionValidator());
            var sqlCompiler = new SqlCompiler().withSessionPlanner((scope, revision) -> new PangrovaPlanner(
                    new MetadataSchemaBuilder(metadata, registry).buildRootSchema(scope),
                    List.of(scope.getCatalog().orElseThrow(), scope.getSchema().orElseThrow())));
            var tracker = new CoordinatorTaskTracker();
            var dispatchContext = QueryDispatcherContext.withDefaults(sqlCompiler,
                    new AccessControlEnforcer(access), new ColumnMaskApplier(access), new RowFilterApplier(access),
                    transport, new TaskScheduler(new LoadBalancedStrategy(), ignored -> Optional.empty()),
                    new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry()), tracker, registry,
                    null, null, 0);
            var statements = new StatementDispatcher(new StatementDispatcherContext(null, List.of(), List.of(), access));
            var dispatcher = new QueryDispatcher(dispatchContext, statements);
            var jobs = GenerationJobStore.class.cast(Proxy.newProxyInstance(
                    GenerationJobStore.class.getClassLoader(), new Class<?>[]{GenerationJobStore.class},
                    (proxy, method, arguments) -> { throw new AssertionError("No public job for vector enrollment"); }));
            var service = new TrainingDatasetStatementService(catalog, store, jobs, access, (sql, actor) -> {
                compileCount.incrementAndGet();
                var relation = dispatcher.compileAuthorizedRelation(sql, actor);
                compiled.set(relation);
                return relation;
            }, new SnapshotGenerationSplitPlanner(registry), "file:/unused-vector-export", registry,
                    reference -> { throw new AssertionError("No artifact storage in vector enrollment"); });
            var state = new QueryStateMachine();
            String queryId = "dataset-vector-enrollment";
            var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(queryId));
            var session = new QuerySession(queryId, Map.of("catalog", "lake", "schema", "ml"),
                    caller.userIdentity(), caller.tenantId(), Optional.empty(), caller.traceContext())
                    .withQueryAuthority(authority);
            try {
                var fixture = new EnrollmentServices(registry, service, store, catalog, grants, policies,
                        compiled, compileCount, expectedIntent);
                verifyEnrollment(fixture, session, first, second, query, sdk, tracker);
            } finally {
                state.tryTransition(org.pangrova.query.api.enums.QueryState.CANCELLED);
                tracker.sealQueryIssuance(queryId);
                authority.cleanupMetadata().requireSuccess();
                tracker.retireQueryIssuance(queryId);
            }
        }
    }

    private record EnrollmentServices(CatalogRegistry registry, TrainingDatasetStatementService service,
            JdbcTrainingDatasetLifecycleStore store, JdbcFeatureCatalogStore catalog, JdbcGrantStore grants,
            JdbcRowPolicyStore policies, AtomicReference<AuthorizedRelation> compiled, AtomicInteger compileCount,
            AtomicReference<Intent> expectedIntent) {}

    private static void verifyEnrollment(EnrollmentServices fixture,
            QuerySession caller, DatasetRetainedSourceAuthorityIntegrationTest.Selected first,
            DatasetRetainedSourceAuthorityIntegrationTest.Selected second, String query,
            HadoopCatalog sdk, CoordinatorTaskTracker tracker) throws Exception {
        var service = fixture.service();
        var store = fixture.store();
        var catalog = fixture.catalog();
        var compileCount = fixture.compileCount();
        Instant until = Instant.now().plusSeconds(180);
        var selectors = new java.util.LinkedHashMap<String, String>();
        selectors.put(second.source().id(), second.source().snapshot());
        selectors.put(first.source().id(), first.source().snapshot());
        var raw = definition(query, selectors, Map.of("left_id", "BIGINT", "right_id", "INTEGER"), until);
        var statement = new CreateTrainingDatasetStatement(VECTOR, 1, false, raw);
        var key = TrainingDatasetStatementService.key(VECTOR, 1, caller);
        assertThatThrownBy(() -> service.create(statement, caller)).hasMessageContaining("not yet qualified");
        assertThat(compileCount).hasValue(0);
        assertThat(store.find(key)).isEmpty();
        assertThatThrownBy(() -> service.createQualificationCandidate(statement, caller))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThat(compileCount).hasValue(0);
        assertThat(catalog.findTrainingDataset(key.id(), key.version())).isEmpty();
        assertThatThrownBy(() -> store.sourceHolds(key)).hasMessageContaining("lifecycle does not exist");

        grantSource(fixture.grants(), second.source().id());
        QualifiedTableName lance = TrainingDatasetSourceRetention.name(second.source());
        fixture.policies().savePolicy(new RowPolicy(0, "dataset-vector-policy", lance.catalog(), lance.schema(), lance.table(),
                "id >= 0", List.of(ROLE), true, 1, null));
        var created = service.createQualificationCandidate(statement, caller);
        var relation = fixture.compiled().get();
        assertThat(created.state()).isEqualTo(State.DEFINED);
        assertThat(created.definition().strategy()).isEqualTo(ReadStrategy.SNAPSHOT);
        assertThat(created.definition().source()).isEqualTo(first.source());
        assertThat(relation.observedPolicies().get(second.source().id()).rowFilter()).hasValueSatisfying(
                filter -> assertThat(filter).contains("0"));
        var members = store.sourceHolds(key);
        assertThat(members).extracting(member -> member.hold().source()).containsExactly(first.source(), second.source());
        assertThat(members).allMatch(member -> member.state() == PinState.ABSENT);
        var primary = members.get(0).hold();
        var secondary = members.get(1).hold();
        assertThat(primary.owner()).isEqualTo(created.definition().pinOwner());
        assertThat(secondary.owner()).isEqualTo(SnapshotPinOwner.forTrainingDataset(DatasetSourceHold.ownerDigest(
                primary.owner(), second.source().id())).id());
        var stored = catalog.findTrainingDataset(key.id(), key.version()).orElseThrow();
        assertThat(stored.sourceSnapshots()).isEqualTo(selectors);
        assertThat(stored.normalizedPlan()).isEqualTo(relation.planBytes());
        assertThat(stored.definitionSha256()).isEqualTo(new TrainingDatasetDefinitionValidator().validate(raw).sha256());
        var reversed = new java.util.LinkedHashMap<String, String>();
        reversed.put(first.source().id(), first.source().snapshot());
        reversed.put(second.source().id(), second.source().snapshot());
        var replay = new CreateTrainingDatasetStatement(VECTOR, 1, true,
                definition(query, reversed, Map.of("right_id", "INTEGER", "left_id", "BIGINT"), until));
        assertThat(service.createQualificationCandidate(replay, caller)).isEqualTo(created);
        verifyHistoricalReplay(service, store, tracker, caller, sdk, replay, query, until, created, members);
        assertThat(store.sourceHolds(key)).isEqualTo(members);
        assertThatThrownBy(() -> service.publish(new PublishTrainingDatasetStatement(VECTOR, 1), caller))
                .hasMessageContaining("not yet qualified");
        assertThat(store.find(key).orElseThrow().readManifestSha256()).isEmpty();

        // The ordinary single-source public path goes through the same real producer.
        Identifier scalar = Identifier.of("lake", "ml", "single_enrollment");
        var single = service.create(new CreateTrainingDatasetStatement(scalar, 1, false,
                definition("SELECT id FROM " + first.source().id(),
                        Map.of(first.source().id(), first.source().snapshot()), Map.of("id", "BIGINT"), until)), caller);
        assertThat(single.definition().source()).isEqualTo(first.source());
        assertThat(store.sourceHolds(single.definition().key())).hasSize(1);

        Identifier wrong = Identifier.of("lake", "ml", "wrong_vector");
        assertThatThrownBy(() -> service.createQualificationCandidate(new CreateTrainingDatasetStatement(wrong, 1, false,
                definition("SELECT id FROM " + first.source().id(), selectors, Map.of("id", "BIGINT"), until)), caller))
                .hasMessageContaining("exact authenticated source set");
        assertThat(store.find(TrainingDatasetStatementService.key(wrong, 1, caller))).isEmpty();

        verifyRetainedMetadata(store, fixture.registry(), caller, key, created, members, relation, fixture.expectedIntent());
    }

    private static void verifyHistoricalReplay(TrainingDatasetStatementService service,
            JdbcTrainingDatasetLifecycleStore store, CoordinatorTaskTracker tracker,
            QuerySession caller, HadoopCatalog sdk, CreateTrainingDatasetStatement replay, String query,
            Instant until, org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version original,
            List<org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus> members) throws Exception {
        var first = members.get(0).hold().source();
        var second = members.get(1).hold().source();
        long nextSnapshot = DatasetRetainedSourceAuthorityIntegrationTest.append(
                sdk.loadTable(TableIdentifier.of("raw", "a")), "vector-enrollment-next", 127L);
        assertThat(Long.toString(nextSnapshot)).isNotEqualTo(first.snapshot());
        // A fresh query lease must restore the original exact vector even after independent data commits.
        String queryId = "dataset-vector-enrollment-replay";
        var state = new QueryStateMachine();
        var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(queryId));
        var fresh = new QuerySession(queryId, Map.of("catalog", "lake", "schema", "ml"),
                caller.userIdentity(), caller.tenantId(), Optional.empty(), caller.traceContext())
                .withQueryAuthority(authority);
        try {
            assertThat(service.createQualificationCandidate(replay, fresh)).isEqualTo(original);
            assertThat(store.sourceHolds(original.definition().key())).isEqualTo(members);
            var changed = new CreateTrainingDatasetStatement(VECTOR, 1, true, definition(query,
                    Map.of(first.id(), Long.toString(nextSnapshot), second.id(), second.snapshot()),
                    Map.of("right_id", "INTEGER", "left_id", "BIGINT"), until));
            assertThatThrownBy(() -> service.createQualificationCandidate(changed, fresh))
                    .hasMessageContaining("already exists");
            assertThat(store.sourceHolds(original.definition().key())).isEqualTo(members);
        } finally {
            state.tryTransition(org.pangrova.query.api.enums.QueryState.CANCELLED);
            tracker.sealQueryIssuance(queryId);
            authority.cleanupMetadata().requireSuccess();
            tracker.retireQueryIssuance(queryId);
        }
    }

    private static void verifyRetainedMetadata(JdbcTrainingDatasetLifecycleStore store, CatalogRegistry registry,
            QuerySession caller, Key key, org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version created,
            List<org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus> members,
            AuthorizedRelation relation, AtomicReference<Intent> expectedIntent) {
        Instant now = Instant.now();
        var permissions = new ArrayList<>(relation.requireReadPermissions());
        permissions.add(new TablePermission(new QualifiedTableName("lake", "ml", "vector_enrollment"),
                Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty()));
        var intent = new Intent(caller.userIdentity().principal(), new DeferredAuthorizationScope(permissions, Optional.empty()));
        expectedIntent.set(intent);
        store.reservePublication(key, intent, now);
        var retention = new TrainingDatasetSourceRetention(registry);
        for (var member : members) {
            var hold = member.hold();
            var version = store.find(key).orElseThrow();
            store.confirmSourceHold(key, intent, hold, admitted -> retention.pin(admitted.source(), admitted.owner(),
                    TrainingDatasetSourceRetention.retainedSession(version, admitted.source()), admitted.catalogSha256()), now);
        }
        var pinned = store.find(key).orElseThrow();
        assertThat(pinned.pinState()).isEqualTo(PinState.PINNED);
        var plan = DatasetRetainedSourceAuthority.inspectCandidate(store, key, intent, now, caller, relation, registry);
        assertThat(plan.sources().keySet()).containsExactlyInAnyOrderElementsOf(
                members.stream().map(member -> member.hold().source().id()).toList());
        assertThat(plan.sources().values()).allMatch(coverage -> coverage.count() > 0);
        assertThat(store.find(key).orElseThrow().readManifestSha256()).isEmpty();
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(State.PUBLISHING);
        store.retire(key, now);
        var expired = created.definition().retentionUntil().plusSeconds(1);
        var claims = store.claimSourceReleases(key, expired);
        assertThat(claims).hasSize(2);
        for (var claim : claims) {
            var hold = claim.hold();
            retention.unpin(hold.source(), hold.owner(),
                    TrainingDatasetSourceRetention.retainedSession(pinned, hold.source()), hold.catalogSha256());
            store.acknowledgeSourceRelease(claim, expired);
        }
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(State.RETIRED);
    }

    private static String definition(String query, Map<String, String> sources, Map<String, String> schema,
            Instant until) {
        return CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of(
                "source_snapshots", sources, "source_query", query, "schema", schema,
                "lineage", sources.keySet().stream().sorted().toList(), "read_strategy", "SNAPSHOT",
                "retention_until_epoch_ms", until.toEpochMilli()));
    }

    private static void grantSource(JdbcGrantStore grants, String source) {
        String[] parts = source.split("\\.", -1);
        grants.addGrant(PrivilegeGrant.of(ROLE, Privilege.SELECT, "TABLE",
                parts[0], parts[1], parts[2], null));
    }

    private static JdbcTrainingDatasetLifecycleStore store(DataSource db, DynamicRbacAccessControl access,
            QuerySession caller, AtomicReference<Intent> expected) {
        var deferredAuthority = new GenerationTransactionAuthority() {
            @Override public AuthorizedDispatch authorize(Connection connection, String tenant, String job) {
                throw new AssertionError("No dispatch in server enrollment test");
            }

            @Override public void requireCurrent(Connection connection, GenerationDispatchSpec specification) {
                throw new AssertionError("No dispatch specification in server enrollment test");
            }

            @Override public void requireCurrent(Connection connection, String tenant, String principal,
                    DeferredAuthorizationScope scope) {
                assertThat(tenant).isEqualTo(caller.tenantId());
                assertThat(principal).isEqualTo(caller.userIdentity().principal());
                assertThat(scope).isEqualTo(expected.get().authorizationScope());
                for (var permission : scope.permissions()) {
                    var table = permission.table();
                    if (permission.privilege() == Privilege.SELECT) {
                        access.checkCanSelectFromTable(caller.userIdentity(), table.catalog(), table.schema(), table.table());
                    } else {
                        access.checkCanAlterTable(caller.userIdentity(), table.catalog(), table.schema(), table.table());
                    }
                }
            }
        };
        return new JdbcTrainingDatasetLifecycleStore(db, (connection, job, dispatch, pages) -> {
            throw new AssertionError("No export in server enrollment test");
        }, deferredAuthority, new JdbcExecutionTransactionFence());
    }
}
