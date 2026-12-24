package org.pangrova.coordinator.feature;

import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.coordinator.query.session.SessionContextConverter;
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
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.common.json.JsonMapperFactory;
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
import java.time.Duration;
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
        withServices(db, registry, caller, first.source().id(),
                (fixture, session, tracker) -> verifyEnrollment(fixture, session, first, second, query, sdk, tracker));
    }

    /** Exercise the same real protected compiler and durable services for a normal public snapshot. */
    static void verifyPublicSnapshot(DataSource db, CatalogRegistry registry, QuerySession caller,
            List<DatasetRetainedSourceAuthorityIntegrationTest.Selected> sources, HadoopCatalog sdk) throws Exception {
        withServices(db, registry, caller, sources.get(0).source().id(),
                (fixture, session, tracker) -> verifyPublicSnapshotPreparation(fixture, session, sources, sdk, tracker));
    }

    @FunctionalInterface
    private interface EnrollmentCheck {
        void verify(EnrollmentServices fixture, QuerySession session, CoordinatorTaskTracker tracker) throws Exception;
    }

    private static void withServices(DataSource db, CatalogRegistry registry, QuerySession caller,
            String sourceId, EnrollmentCheck check) throws Exception {
        var roles = new JdbcRoleStore(db);
        roles.createRole(Role.of(ROLE));
        roles.grantRoleToUser(UserRoleAssignment.of(caller.userIdentity().principal(), ROLE));
        var grants = new JdbcGrantStore(db);
        grants.addGrant(PrivilegeGrant.of(ROLE, Privilege.ALL, "SCHEMA", "lake", "ml", null, null));
        grantSource(grants, sourceId);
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
            java.util.function.Function<JdbcTrainingDatasetLifecycleStore, TrainingDatasetStatementService> services =
                    durable -> new TrainingDatasetStatementService(new JdbcFeatureCatalogStore(db), durable, jobs, access,
                            (sql, actor, selected, metadataOnlyDeployments) -> {
                                compileCount.incrementAndGet();
                                var relation = dispatcher.compileAuthorizedRelation(sql, actor, selected, metadataOnlyDeployments);
                                compiled.set(relation);
                                return relation;
                            }, new SnapshotGenerationSplitPlanner(registry), "file:/unused-vector-export", registry,
                            reference -> { throw new AssertionError("No artifact storage in vector enrollment"); },
                            java.util.Optional.empty());
            var persisted = new EnrollmentPersistence(db, store, services.apply(store),
                    store(db, access, caller, expectedIntent), services, catalog);
            var state = new QueryStateMachine();
            String queryId = "dataset-vector-enrollment";
            var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(queryId));
            var session = new QuerySession(queryId, Map.of("catalog", "lake", "schema", "ml"),
                    caller.userIdentity(), caller.tenantId(), Optional.empty(), caller.traceContext(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                    .withQueryAuthority(authority);
            try {
                var fixture = new EnrollmentServices(registry, persisted, grants, policies,
                        compiled, compileCount, expectedIntent);
                check.verify(fixture, session, tracker);
            } finally {
                state.tryTransition(org.pangrova.query.api.enums.QueryState.CANCELLED);
                tracker.sealQueryIssuance(queryId);
                authority.cleanupMetadata().requireSuccess();
                tracker.retireQueryIssuance(queryId);
            }
        }
    }

    private record EnrollmentPersistence(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            TrainingDatasetStatementService service, JdbcTrainingDatasetLifecycleStore reopened,
            java.util.function.Function<JdbcTrainingDatasetLifecycleStore, TrainingDatasetStatementService> services,
            JdbcFeatureCatalogStore catalog) {}

    private record EnrollmentServices(CatalogRegistry registry, EnrollmentPersistence persistence,
            JdbcGrantStore grants, JdbcRowPolicyStore policies, AtomicReference<AuthorizedRelation> compiled,
            AtomicInteger compileCount, AtomicReference<Intent> expectedIntent) {}

    private static void verifyPublicSnapshotPreparation(EnrollmentServices fixture, QuerySession caller,
            List<DatasetRetainedSourceAuthorityIntegrationTest.Selected> sources, HadoopCatalog sdk,
            CoordinatorTaskTracker tracker) throws Exception {
        var persistence = fixture.persistence();
        var service = persistence.service();
        var store = persistence.store();
        Identifier name = Identifier.of("lake", "ml", "public_snapshot");
        Key key = TrainingDatasetStatementService.key(name, 1, caller);
        var original = sources.stream().map(DatasetRetainedSourceAuthorityIntegrationTest.Selected::source).toList();
        var snapshots = new java.util.TreeMap<String, String>();
        original.forEach(source -> snapshots.put(source.id(), source.snapshot()));
        boolean vector = sources.size() > 1;
        String sql = vector ? "SELECT a.id AS left_id, b.id AS right_id FROM " + original.get(0).id()
                + " a JOIN " + original.get(1).id() + " b ON a.id=b.id" : "SELECT id FROM " + original.get(0).id();
        var schema = vector ? Map.of("left_id", "BIGINT", "right_id", "BIGINT") : Map.of("id", "BIGINT");
        var raw = definition(sql, snapshots, schema, Instant.now().plus(Duration.ofMinutes(10)));
        var statement = new CreateTrainingDatasetStatement(name, 1, false, raw);
        if (vector) {
            assertThatThrownBy(() -> service.create(statement, caller)).isInstanceOf(AuthorizationDeniedException.class);
            grantSource(fixture.grants(), original.get(1).id());
        }
        var created = service.create(statement, caller);
        assertThat(created.state()).isEqualTo(TrainingDatasetState.DEFINED);
        assertThat(created.definition().publicSnapshotVector()).isEqualTo(vector);
        var enrolled = store.sourceHolds(key);
        assertThat(enrolled).extracting(member -> member.hold().source()).containsExactlyElementsOf(original);
        fixture.expectedIntent().set(intent(key, caller, fixture.compiled().get()));
        var published = service.publish(new PublishTrainingDatasetStatement(name, 1), caller);
        assertThat(published.state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(published.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
        assertThat(published.export()).isEmpty();
        verifySqlDescription(service, caller, published, original);
        assertThat(store.sourceHolds(key)).extracting(member -> member.hold())
                .containsExactlyElementsOf(enrolled.stream().map(member -> member.hold()).toList());
        String manifest = published.readManifestSha256().orElseThrow();

        // Ordinary independent append: the published reference must continue selecting the old snapshot.
        for (var source : sources) {
            long newer = DatasetRetainedSourceAuthorityIntegrationTest.append(
                    sdk.loadTable(TableIdentifier.of("raw", source.table())), "after-public-snapshot", 8L);
            assertThat(Long.toString(newer)).isNotEqualTo(source.source().snapshot());
        }

        var restarted = persistence.services().apply(persistence.reopened());
        var anchors = new JdbcExecutionAnchorStore(persistence.db());
        String readId = "dataset-public-snapshot-read";
        var anchor = anchors.tryAcquireLimitedQuery(readId, "coordinator", "snapshot-read-fixture",
                Duration.ofMinutes(2), caller.tenantId(), 4).orElseThrow().anchor();
        var state = new QueryStateMachine();
        var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(readId));
        var reader = new QuerySession(readId, caller.sessionProperties(), caller.userIdentity(), caller.tenantId(),
                Optional.empty(), caller.traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(authority);
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        ReadRequest request;
        try {
            verifySqlDescription(restarted, reader, published, original);
            if (vector) {
                var secondary = original.get(1);
                revokeSource(fixture.grants(), TrainingDatasetSourceRetention.name(secondary));
                assertThatThrownBy(() -> restarted.snapshotRead(key, reader, manifest))
                        .isInstanceOf(AuthorizationDeniedException.class);
                grantSource(fixture.grants(), secondary.id());
            }
            var read = restarted.snapshotRead(key, reader, manifest);
            assertThat(read.version()).isEqualTo(published);
            assertThat(read.sql()).isEqualTo(sql);
            assertThat(read.intent()).isEqualTo(published.intent().orElseThrow());
            var fence = read.session().snapshotReadFence().orElseThrow();
            assertThat(fence.sourceCount()).isEqualTo(sources.size());
            for (var row : enrolled) {
                var hold = row.hold();
                var selected = TrainingDatasetSourceRetention.name(hold.source());
                String selector = PlanningSnapshotSelectors.tableKey(selected.catalog(), selected.schema(), selected.table());
                assertThat(read.session().sourceSnapshots()).containsEntry(selector, Long.parseLong(hold.source().snapshot()));
                assertThat(fence.requireSource(selector).sourceIdentity()).isEqualTo(hold.readIdentity());
                assertThat(fence.requireSource(selector).catalogSha256()).isEqualTo(hold.catalogSha256());
            }
            assertThat(fence.planSha256()).isEqualTo(
                    persistence.catalog().findTrainingDataset(key.id(), key.version()).orElseThrow()
                            .normalizedPlanSha256());
            request = ReadRequest.snapshot(key, manifest, reader.userIdentity().principal(), readId,
                    published.definition().columns(), anchor.ownerId(), anchor.ownerIncarnation(),
                    anchor.fencingToken(), now.plusSeconds(60));
            var lease = persistence.reopened().prepareRead(request, read.intent(), now);
            assertThat(lease.state()).isEqualTo(TrainingDatasetReadState.PREPARING);
            assertThat(lease.request()).isEqualTo(request);
            assertThat(persistence.reopened().findRead(caller.tenantId(), readId)).contains(lease);
            assertThat(persistence.reopened().prepareRead(request, read.intent(), now)).isEqualTo(lease);
            // This test owns only metadata preparation: no Worker task or data ticket is issued.
            assertThat(persistence.reopened().requestClose(caller.tenantId(), readId,
                    reader.userIdentity().principal(), now).orElseThrow().state()).isEqualTo(TrainingDatasetReadState.CLOSING);
        } finally {
            state.tryTransition(org.pangrova.query.api.enums.QueryState.CANCELLED);
            tracker.sealQueryIssuance(readId);
            authority.cleanupMetadata().requireSuccess();
            tracker.retireQueryIssuance(readId);
            assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
        }
        assertThat(persistence.reopened().reconcileSnapshotRead(request, now.plusSeconds(1))).isTrue();
        assertThat(persistence.reopened().findRead(caller.tenantId(), readId).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.DRAINED);
        assertThat(store.find(key)).contains(published);
        assertThat(store.sourceHolds(key)).allSatisfy(member -> assertThat(member.state()).isEqualTo(TrainingDatasetPinState.PINNED));
        if (vector) {
            assertThat(restarted.publish(new PublishTrainingDatasetStatement(name, 1), caller)).isEqualTo(published);
            try (var connection = persistence.db().getConnection(); var sqlStatement = connection.createStatement()) {
                String where = " WHERE dataset_name='public_snapshot' AND version=1";
                try (var rows = sqlStatement.executeQuery("SELECT jsonb_array_length(snapshot_member_vector),"
                        + " snapshot_member_vector=dataset_snapshot_member_vector(training_dataset_lifecycle)"
                        + " FROM training_dataset_lifecycle" + where)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getInt(1)).isEqualTo(2);
                    assertThat(rows.getBoolean(2)).isTrue();
                }
                assertThatThrownBy(() -> sqlStatement.executeUpdate("UPDATE training_dataset_lifecycle "
                        + "SET snapshot_member_vector=snapshot_member_vector-1" + where))
                        .isInstanceOf(java.sql.SQLException.class);
                assertThatThrownBy(() -> sqlStatement.executeUpdate("UPDATE training_dataset_lifecycle "
                        + "SET snapshot_manifest_sha256=repeat('0',64)" + where))
                        .isInstanceOf(java.sql.SQLException.class);
                assertThatThrownBy(() -> sqlStatement.executeUpdate("UPDATE training_dataset_lifecycle "
                        + "SET public_source_vector=FALSE" + where)).isInstanceOf(java.sql.SQLException.class);
            }
            assertThat(restarted.retire(key, caller).state()).isEqualTo(TrainingDatasetState.RETIRING);
            assertThat(store.claimSourceReleases(key, now)).isEmpty();
            release(fixture, published, now);
            assertThat(store.sourceHolds(key)).allSatisfy(member ->
                    assertThat(member.state()).isEqualTo(TrainingDatasetPinState.RELEASED));
        }
    }

    private static void verifyEnrollment(EnrollmentServices fixture,
            QuerySession caller, DatasetRetainedSourceAuthorityIntegrationTest.Selected first,
            DatasetRetainedSourceAuthorityIntegrationTest.Selected second, String query,
            HadoopCatalog sdk, CoordinatorTaskTracker tracker) throws Exception {
        var service = fixture.persistence().service();
        var store = fixture.persistence().store();
        var catalog = fixture.persistence().catalog();
        var compileCount = fixture.compileCount();
        Instant until = Instant.now().plusSeconds(180);
        var selectors = new java.util.LinkedHashMap<String, String>();
        selectors.put(second.source().id(), second.source().snapshot());
        selectors.put(first.source().id(), first.source().snapshot());
        var raw = definition(query, selectors, Map.of("left_id", "BIGINT", "right_id", "INTEGER"), until);
        var statement = new CreateTrainingDatasetStatement(VECTOR, 1, false, raw);
        var key = TrainingDatasetStatementService.key(VECTOR, 1, caller);
        assertThatThrownBy(() -> service.create(statement, caller)).isInstanceOf(AuthorizationDeniedException.class);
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
        assertThat(created.state()).isEqualTo(TrainingDatasetState.DEFINED);
        assertThat(created.definition().strategy()).isEqualTo(TrainingDatasetReadStrategy.SNAPSHOT);
        assertThat(created.definition().source()).isEqualTo(first.source());
        verifySqlDescription(service, caller, created, List.of(first.source(), second.source()));
        assertThat(relation.observedPolicies().get(second.source().id()).rowFilter()).hasValueSatisfying(
                filter -> assertThat(filter).contains("0"));
        var members = store.sourceHolds(key);
        assertThat(members).extracting(member -> member.hold().source()).containsExactly(first.source(), second.source());
        assertThat(members).allMatch(member -> member.state() == TrainingDatasetPinState.ABSENT);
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
        fixture.expectedIntent().set(intent(single.definition().key(), caller, fixture.compiled().get()));
        var published = service.publish(new PublishTrainingDatasetStatement(scalar, 1), caller);
        assertThat(published.state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        assertThat(published.readManifestSha256()).isPresent();
        verifySqlDescription(service, caller, published, List.of(first.source()));
        release(fixture, published, Instant.now());

        Identifier wrong = Identifier.of("lake", "ml", "wrong_vector");
        assertThatThrownBy(() -> service.createQualificationCandidate(new CreateTrainingDatasetStatement(wrong, 1, false,
                definition("SELECT id FROM " + first.source().id(), selectors, Map.of("id", "BIGINT"), until)), caller))
                .hasMessageContaining("exact authenticated source set");
        assertThat(store.find(TrainingDatasetStatementService.key(wrong, 1, caller))).isEmpty();

        verifyRetainedMetadata(fixture, caller, created, relation, tracker, sdk);
        verifyTerminalMemberFailure(fixture, caller, query, selectors, until);
    }

    private static StatementResult describeSql(TrainingDatasetStatementService service, QuerySession caller, Key key) {
        var factory = new MetadataExecutionFactory(Map.of());
        TrainingDatasetMetadataTasks.register(factory, service);
        var statement = new AntlrSqlParser().parse("DESCRIBE TRAINING DATASET "
                + key.id().catalogName() + "." + key.id().schemaName() + "." + key.id().datasetName()
                + " VERSION " + key.version());
        return factory.execute(statement, new StatementExecutionContext(null, caller.queryId(), caller));
    }

    private static void verifySqlDescription(TrainingDatasetStatementService service, QuerySession caller,
            Version expected, List<Source> sources) throws Exception {
        var key = expected.definition().key();
        var result = describeSql(service, caller, key);
        assertThat(result.category()).isEqualTo(StatementCategory.SHOW);
        assertThat(result.columnNames()).containsExactly("catalog_name", "schema_name", "dataset_name", "version",
                "state", "read_strategy", "job_id", "generation", "manifest_sha256", "schema_sha256", "row_count",
                "retention_until_epoch_ms", "source_versions_json");
        assertThat(result.columnTypes()).containsEntry("source_versions_json", PangrovaType.VARCHAR);
        assertThat(result.rows()).hasSize(1);
        var row = result.rows().get(0);
        assertThat(row.getString("state")).isEqualTo(expected.state().name());
        assertThat(row.getString("manifest_sha256")).isEqualTo(expected.readManifestSha256().orElse(null));
        var sourceVersions = sources.stream().map(source -> new TrainingDatasetStatementService.SourceVersion(
                source.id(), source.format(), source.snapshot())).toList();
        assertThat(service.describeVersion(key, caller).sourceVersions()).containsExactlyElementsOf(sourceVersions);
        var json = JsonMapperFactory.create();
        com.fasterxml.jackson.databind.JsonNode expectedJson = json.valueToTree(sourceVersions);
        assertThat(json.readTree(row.getString("source_versions_json"))).isEqualTo(expectedJson);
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
                caller.userIdentity(), caller.tenantId(), Optional.empty(), caller.traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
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

    private static Intent intent(Key key, QuerySession caller, AuthorizedRelation relation) {
        var permissions = new ArrayList<>(relation.requireReadPermissions());
        permissions.add(new TablePermission(new QualifiedTableName(key.id().catalogName(), key.id().schemaName(),
                key.id().datasetName()), Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty()));
        return new Intent(caller.userIdentity().principal(), new DeferredAuthorizationScope(permissions, Optional.empty()));
    }

    private static void verifyRetainedMetadata(EnrollmentServices fixture, QuerySession caller, Version created,
            AuthorizedRelation relation, CoordinatorTaskTracker tracker, HadoopCatalog sdk) throws Exception {
        var persistence = fixture.persistence();
        var store = persistence.store();
        var service = persistence.service();
        Key key = created.definition().key();
        fixture.expectedIntent().set(intent(key, caller, relation));
        var originalMembers = store.sourceHolds(key);
        var secondary = TrainingDatasetSourceRetention.name(originalMembers.get(1).hold().source());
        revokeSource(fixture.grants(), secondary);
        assertThatThrownBy(() -> describeSql(service, caller, key)).isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> service.qualifyPublication(key, caller)).isInstanceOf(AuthorizationDeniedException.class);
        assertThat(store.find(key)).contains(created);
        assertThat(store.sourceHolds(key)).isEqualTo(originalMembers);
        grantSource(fixture.grants(), secondary.toString());
        var receipt = service.qualifyPublication(key, caller);
        var pinned = store.find(key).orElseThrow();
        assertThat(pinned.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
        assertThat(pinned.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(receipt.memberCount()).isEqualTo(2);
        assertThat(pinned.readManifestSha256()).isEmpty();
        DatasetRetainedSourceAuthorityIntegrationTest.append(sdk.loadTable(TableIdentifier.of("raw", "a")),
                "qualification-after-publish", 257L);
        // A newly constructed persistence and service use the same exact stored definition and owner set.
        var restarted = persistence.services().apply(persistence.reopened());
        assertThat(restarted.qualifyPublication(key, caller)).isEqualTo(receipt);
        verifyMetadataRead(fixture, caller, pinned, receipt, restarted, tracker, secondary);
        release(fixture, pinned, Instant.now());
    }

    private static void verifyMetadataRead(EnrollmentServices fixture, QuerySession caller, Version pinned,
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotQualificationReceipt receipt,
            TrainingDatasetStatementService restarted, CoordinatorTaskTracker tracker, QualifiedTableName secondary) {
        var persistence = fixture.persistence();
        var store = persistence.reopened();
        Key key = pinned.definition().key();
        String queryId = "dataset-enrollment-qualification-read";
        var anchors = new JdbcExecutionAnchorStore(persistence.db());
        var anchor = anchors.tryAcquireLimitedQuery(queryId, "coordinator", "server-enrollment-fixture",
                Duration.ofMinutes(2), caller.tenantId(), 4).orElseThrow().anchor();
        var state = new QueryStateMachine();
        var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(queryId));
        var fresh = new QuerySession(queryId, Map.of("catalog", "lake", "schema", "ml"),
                caller.userIdentity(), caller.tenantId(), Optional.empty(), caller.traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty())
                .withQueryAuthority(authority);
        Instant now = Instant.now();
        ReadRequest request = ReadRequest.snapshot(key, receipt.manifestSha256(), pinned.intent().orElseThrow().principal(), queryId,
                pinned.definition().columns(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                now.plusSeconds(60));
        Instant expired = pinned.definition().retentionUntil().plusSeconds(1);
        try {
            revokeSource(fixture.grants(), secondary);
            assertThatThrownBy(() -> restarted.prepareQualificationRead(request, fresh))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThat(store.snapshotQualifications().findQualification(caller.tenantId(), queryId)).isEmpty();
            grantSource(fixture.grants(), secondary.toString());
            var metadata = restarted.prepareQualificationRead(request, fresh);
            assertThat(metadata.lease().state()).isEqualTo(TrainingDatasetReadState.PREPARING);
            assertThat(metadata.coverageSha256()).isEqualTo(receipt.coverageSha256());
            var first = metadata.page(secondary.toString(), metadata.start(secondary.toString()), 1);
            assertThat(first.members()).hasSize(1);
            var reopened = restarted.prepareQualificationRead(request, fresh);
            assertThat(reopened.page(secondary.toString(), first.next(), 2))
                    .isEqualTo(metadata.page(secondary.toString(), first.next(), 2));
            assertThat(store.findRead(caller.tenantId(), queryId)).isEmpty();
            assertThat(store.activateRead(request, now)).isFalse();
            store.retire(key, now);
            assertThat(store.snapshotQualifications().closeQualification(request, now)).isTrue();
            assertThat(store.snapshotQualifications().reconcileQualification(request, expired)).isFalse();
            assertThat(store.claimSourceReleases(key, expired)).isEmpty();
        } finally {
            state.tryTransition(org.pangrova.query.api.enums.QueryState.CANCELLED);
            tracker.sealQueryIssuance(queryId);
            authority.cleanupMetadata().requireSuccess();
            tracker.retireQueryIssuance(queryId);
        }
        assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
        assertThat(store.snapshotQualifications().reconcileQualification(request, expired)).isTrue();
        assertThat(store.snapshotQualifications().findQualification(caller.tenantId(), queryId).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.DRAINED);
    }

    private static void verifyTerminalMemberFailure(EnrollmentServices fixture, QuerySession caller,
            String query, Map<String, String> selectors, Instant until) {
        var persistence = fixture.persistence();
        var store = persistence.store();
        var service = persistence.service();
        Identifier failing = Identifier.of("lake", "ml", "terminal_member_failure");
        var created = service.createQualificationCandidate(new CreateTrainingDatasetStatement(failing, 1, false,
                definition(query, selectors, Map.of("left_id", "BIGINT", "right_id", "INTEGER"), until)), caller);
        Key key = created.definition().key();
        fixture.expectedIntent().set(intent(key, caller, fixture.compiled().get()));
        var members = store.sourceHolds(key);
        DatasetSourceHold rejected = members.get(1).hold();
        var sourceName = TrainingDatasetSourceRetention.name(rejected.source());
        var session = SessionContextConverter.toConnectorSession(caller, sourceName.catalog(), sourceName.schema());
        var retention = new TrainingDatasetSourceRetention(fixture.registry(), java.util.Optional.empty());
        assertThat(retention.revokeUnconfirmed(rejected.source(), rejected.owner(), session, rejected.catalogSha256()))
                .isTrue();
        assertThatThrownBy(() -> service.qualifyPublication(key, caller)).isInstanceOf(RuntimeException.class);
        var partial = store.find(key).orElseThrow();
        assertThat(partial.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        assertThat(partial.readManifestSha256()).isEmpty();
        assertThat(store.sourceHolds(key)).extracting(status -> status.state())
                .containsExactly(TrainingDatasetPinState.PINNED, TrainingDatasetPinState.INTENDED);
        assertThatThrownBy(() -> service.qualifyPublication(key, caller)).isInstanceOf(RuntimeException.class);
        assertThat(store.sourceHolds(key)).extracting(status -> status.state())
                .containsExactly(TrainingDatasetPinState.PINNED, TrainingDatasetPinState.INTENDED);
        release(fixture, partial, Instant.now());
    }

    private static void release(EnrollmentServices fixture, Version version, Instant now) {
        var store = fixture.persistence().store();
        Key key = version.definition().key();
        store.retire(key, now);
        var expired = version.definition().retentionUntil().plusSeconds(1);
        var retention = new TrainingDatasetSourceRetention(fixture.registry(), java.util.Optional.empty());
        var claims = store.claimSourceReleases(key, expired);
        assertThat(claims).hasSize(store.sourceHolds(key).size());
        for (var claim : claims) {
            var hold = claim.hold();
            var session = TrainingDatasetSourceRetention.retainedSession(version, hold.source());
            if (claim.action() == TrainingDatasetReleaseAction.REVOKE_UNCERTAIN) {
                assertThat(retention.revokeUnconfirmed(hold.source(), hold.owner(), session, hold.catalogSha256())).isTrue();
            } else {
                retention.unpin(hold.source(), hold.owner(), session, hold.catalogSha256());
            }
            store.acknowledgeSourceRelease(claim, expired);
        }
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
    }

    private static void revokeSource(JdbcGrantStore grants, QualifiedTableName name) {
        assertThat(grants.revokeGrants(ROLE, Privilege.SELECT, name.catalog(), name.schema(), name.table())).isOne();
    }

    private static String definition(String query, Map<String, String> sources, Map<String, String> schema,
            Instant until) {
        var definition = JsonMapperFactory.shared().valueToTree(Map.of(
                "source_snapshots", sources, "source_query", query, "schema", schema,
                "lineage", sources.keySet().stream().sorted().toList(), "read_strategy", "SNAPSHOT",
                "retention_until_epoch_ms", until.toEpochMilli()));
        if (sources.size() > 1) {
            ((com.fasterxml.jackson.databind.node.ObjectNode) definition).set("source_consistency",
                    org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence.reference(
                            definition.path("source_snapshots"), "8".repeat(64)));
        }
        return CanonicalJsonMapper.writeValueAsStringUnchecked(definition);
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
