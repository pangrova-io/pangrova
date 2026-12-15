package org.pangrova.coordinator.feature;

import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.IcebergSplitManager;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogHealthStatus;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real Iceberg retained tags and PostgreSQL member transactions; no public multi-member route is enabled. */
class DatasetRetainedSourceAuthorityIntegrationTest extends ContainerTestBase {
    static final Instant NOW = Instant.parse("2026-10-01T00:00:00Z");
    private static final String SHA = "a".repeat(64);
    private static final String JOIN_SQL = "SELECT a.id AS left_id, b.id AS right_id "
            + "FROM lake.raw.a a JOIN lake.raw.b b ON a.id=b.id";
    private static final String SINGLE_SQL = "SELECT id FROM lake.raw.a";
    private static final String USER_TAG = "mutable_user_release";
    @TempDir Path warehouse;

    @Test
    void exactTwoSourceFenceRequiresEveryDurableOwnerAndCurrentSelect() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    static void verify(DataSource db, Path warehouse) throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("raw"));
            var metadata = new IcebergMetadata(catalog, "lake");
            var context = new QuerySession("fixture-read", Map.of(),
                    new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant-a", Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var session = SessionContextConverter.toConnectorSession(context, "lake", "raw");
            var firstInitial = createSource(catalog, metadata, session, "a");
            var secondInitial = createSource(catalog, metadata, session, "b");
            var firstTable = catalog.loadTable(TableIdentifier.of("raw", "a"));
            var secondTable = catalog.loadTable(TableIdentifier.of("raw", "b"));

            // Deliberately pick A_old / B_new, where A moved before B_new
            // existed. This is an explicit version set, not an atomic latest cut.
            long firstOld = Long.parseLong(firstInitial.source().snapshot());
            long firstNew = append(firstTable, "before-enroll", 8L);
            long secondNew = append(secondTable, "before-enroll", 9L);
            assertThat(firstNew).isNotEqualTo(firstOld);
            assertThat(secondNew).isNotEqualTo(Long.parseLong(secondInitial.source().snapshot()));
            var first = selectSource(metadata, session, "a", Long.toString(firstOld));
            var second = selectSource(metadata, session, "b", Long.toString(secondNew));
            assertThat(first.selection().sourceIdentity()).isEqualTo(firstInitial.selection().sourceIdentity());
            assertThat(firstTable.currentSnapshot().snapshotId()).isEqualTo(firstNew);
            firstTable.manageSnapshots().createTag(USER_TAG, firstOld).commit();
            secondTable.manageSnapshots().createTag(USER_TAG, secondNew).commit();
            var manager = new IcebergSplitManager("lake", catalog, new IcebergExpressionToSubstrait(), metadata);
            var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of("warehouse", warehouse.toString()), "", Set.of("tenant-a"));
            var registry = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(db)),
                    new PostgresCatalogDeploymentRepository(db), d -> new FixtureCatalog(d, ignored -> metadata, manager), null, null);
            try {
                registry.register(descriptor);
                var tracker = new org.pangrova.coordinator.task.CoordinatorTaskTracker();
                var state = new org.pangrova.query.lifecycle.QueryStateMachine();
                var authority = state.bindConnectorAuthority(tracker.openQueryIssuance(context.queryId()));
                var admitted = context.withQueryAuthority(authority);
                var actor = SessionContextConverter.toConnectorSession(admitted, "lake", "raw");
                try {
                    authority.beginMetadata("lake", () -> registry.getCatalog("lake").getMetadata(actor));
                    verifyMembers(db, metadata, session, firstTable, secondTable,
                            first, second, compile(List.of(first, second), JOIN_SQL),
                            new PlanningFixture(registry, admitted,
                                    RetainedCatalogDeployment.open(registry, "lake", "tenant-a").fingerprint()));
                } finally {
                    state.tryTransition(org.pangrova.query.api.enums.QueryState.CANCELLED);
                    tracker.sealQueryIssuance(context.queryId());
                    authority.cleanupMetadata().requireSuccess();
                    tracker.retireQueryIssuance(context.queryId());
                }
                verifySingle(db, metadata, session, first, compile(List.of(first), SINGLE_SQL), registry, context);
            } finally {
                registry.shutdown();
            }
        }
    }

    private record PlanningFixture(CatalogRegistry registry, QuerySession context, String catalogSha) {}

    private static void verifyMembers(DataSource db, IcebergMetadata metadata, ConnectorSession session,
            Table firstTable, Table secondTable, Selected first, Selected second, AuthorizedRelation relation,
            PlanningFixture fixture) throws Exception {
        var registry = fixture.registry();
        var context = fixture.context();
        var catalogSha = fixture.catalogSha();
        var firstFiles = filesAt(firstTable, first.source().snapshot());
        var secondFiles = filesAt(secondTable, second.source().snapshot());
        assertThat(firstFiles).hasSize(1);
        assertThat(secondFiles).hasSize(2);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "candidate"), 1);
        var schema = DurableTabularExportPlanner.trainingOutputSchema(relation).toByteArray();
        var definition = new Definition(key, first.source(), relation.outputNames(),
                Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema), NOW.plusSeconds(60),
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("candidate")).id(),
                TrainingDatasetReadStrategy.SNAPSHOT, catalogSha);
        var a = new DatasetSourceHold(first.source(), catalogSha, first.selection().sourceIdentity(), definition.pinOwner());
        var b = new DatasetSourceHold(second.source(), catalogSha, second.selection().sourceIdentity(),
                SnapshotPinOwner.forTrainingDataset(DatasetSourceHold.ownerDigest(
                        definition.pinOwner(), second.source().id())).id());
        var selectors = Map.of(first.source().id(), first.source().snapshot(),
                second.source().id(), second.source().snapshot());
        var logical = logical(key, selectors, relation, JOIN_SQL);
        var permissions = new ArrayList<>(relation.requireReadPermissions());
        permissions.add(new TablePermission(new QualifiedTableName("lake", "ml", "candidate"),
                Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty()));
        var intent = new Intent("owner", new DeferredAuthorizationScope(permissions, Optional.empty()));
        var store = store(db, intent);
        var candidate = store.createWithSources(logical, definition, List.of(b, a), false, NOW);
        var persisted = new JdbcFeatureCatalogStore(db).findTrainingDataset(key.id(), key.version()).orElseThrow();
        verifyEnrolledAuthority(candidate, persisted, store.sourceHolds(key), a, b);

        var provider = metadata.getRetainedSnapshotPinProvider(session).orElseThrow();
        store.reservePublication(key, intent, NOW);
        var partial = store.confirmSourceHold(key, intent, a, hold ->
                provider.pinRetainedSnapshot("lake", "raw", "a", hold.source().snapshot(),
                        SnapshotPinOwner.fromId(hold.owner()), first.identity()), NOW);
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.pinnedFence(partial, persisted,
                store.sourceHolds(key), relation, unexpectedOwner())).hasMessageContaining("every source hold");
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.qualificationPlanner(registry).inspectCandidate(store, key, intent, NOW,
                context, relation)).hasMessageContaining("every confirmed source hold");

        // Even while the second exact hold is pending, independent writers
        // and a mutable ordinary user tag must not change the enrolled tuple.
        advanceTags(metadata, session, firstTable, secondTable, "partial", 10L, 11L);
        var partialRelation = rebind(metadata, session, first, second);
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.pinnedFence(partial, persisted,
                store.sourceHolds(key), partialRelation, unexpectedOwner())).hasMessageContaining("every source hold");
        var pinned = store.confirmSourceHold(key, intent, b, hold ->
                provider.pinRetainedSnapshot("lake", "raw", "b", hold.source().snapshot(),
                        SnapshotPinOwner.fromId(hold.owner()), second.identity()), NOW);
        provider.validateRetainedSnapshot("lake", "raw", "a", a.source().snapshot(),
                SnapshotPinOwner.fromId(a.owner()), first.identity());
        provider.validateRetainedSnapshot("lake", "raw", "b", b.source().snapshot(),
                SnapshotPinOwner.fromId(b.owner()), second.identity());
        var durable = store.sourceHolds(key);
        var fence = verifiedFence(provider, pinned, persisted, durable, relation, List.of(a, b));
        assertThat(fence.sourceCount()).isEqualTo(2);
        assertThat(fence.requireSource(a.source().id()).sourceIdentity()).isEqualTo(a.readIdentity());
        assertThat(fence.requireSource(b.source().id()).sourceIdentity()).isEqualTo(b.readIdentity());
        assertThat(pinned.state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        var planning = inspectLockedCandidate(db, store, key, intent, context, relation, registry, provider);
        requireCoverage(planning, a, b);
        requireManifestVector(definition, persisted, intent, a, b, planning.manifestSha256());

        // Move both ordinary references again after complete confirmation.
        // Reload the exact stored selections and compile against their numeric
        // snapshots, never the current head or re-resolved tag.
        var moved = advanceTags(metadata, session, firstTable, secondTable, "confirmed", 12L, 13L);
        assertThat(moved.get(0).source().snapshot()).isNotEqualTo(first.source().snapshot());
        assertThat(moved.get(1).source().snapshot()).isNotEqualTo(second.source().snapshot());
        assertThat(filesAt(firstTable, moved.get(0).source().snapshot())).isNotEqualTo(firstFiles);
        assertThat(filesAt(secondTable, moved.get(1).source().snapshot())).isNotEqualTo(secondFiles);
        assertThat(filesAt(firstTable, first.source().snapshot())).isEqualTo(firstFiles);
        assertThat(filesAt(secondTable, second.source().snapshot())).isEqualTo(secondFiles);
        provider.validateRetainedSnapshot("lake", "raw", "a", a.source().snapshot(),
                SnapshotPinOwner.fromId(a.owner()), first.identity());
        provider.validateRetainedSnapshot("lake", "raw", "b", b.source().snapshot(),
                SnapshotPinOwner.fromId(b.owner()), second.identity());
        var restarted = store(db, intent);
        var reloaded = restarted.find(key).orElseThrow();
        var reloadedLogical = new JdbcFeatureCatalogStore(db)
                .findTrainingDataset(key.id(), key.version()).orElseThrow();
        assertThat(reloadedLogical.sourceSnapshots()).isEqualTo(selectors);
        assertThat(restarted.sourceHolds(key)).isEqualTo(durable);
        assertThat(DatasetRetainedSourceAuthority.pinnedFence(reloaded, reloadedLogical,
                restarted.sourceHolds(key), rebind(metadata, session, first, second), validateOwner(provider))).isEqualTo(fence);
        assertThat(inspectLockedCandidate(db, restarted, key, intent, context,
                rebind(metadata, session, first, second), registry, provider)).isEqualTo(planning);
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.qualificationPlanner(registry).inspectCandidate(restarted, key, intent, NOW,
                context, compile(moved, JOIN_SQL)))
                .hasMessageContaining("Dataset compiled selected member differs from its retained source");
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.pinnedFence(reloaded, reloadedLogical,
                restarted.sourceHolds(key), compile(moved, JOIN_SQL), unexpectedOwner()))
                .hasMessageContaining("Immutable snapshot read lost exact source binding");

        verifyIncompletePlan(pinned, persisted, durable, relation, a.source().id());

        verifyLostSecondaryOwner(provider, restarted, key, reloadedLogical,
                rebind(metadata, session, first, second), a, b);

        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.qualificationPlanner(registry).inspectCandidate(restarted, key, intent, NOW, context,
                rebind(metadata, session, first, second)))
                .isInstanceOf(org.pangrova.connector.api.exception.SnapshotExpiredException.class);
        assertThatThrownBy(() -> org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.snapshotManifestSha256(
                definition, persisted, intent.principal(), DeferredAuthorizationScopeCodec.sha256(
                        intent.authorizationScope()), a.readIdentity())).hasMessageContaining("scalar logical");
        assertThatThrownBy(() -> store.markSnapshotPublished(key,
                new SnapshotPublication(planning.manifestSha256(), a.readIdentity(), NOW), intent, NOW))
                .hasStackTraceContaining("multi-source reads not qualified");
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.PUBLISHING);
        retireMembers(store, key, provider, first, second, a, b);
    }

    private static void retireMembers(JdbcTrainingDatasetLifecycleStore store, Key key,
            SnapshotPinProvider provider, Selected first, Selected second, DatasetSourceHold a, DatasetSourceHold b) {
        store.retire(key, NOW);
        var expired = NOW.plusSeconds(61);
        var claims = store.claimSourceReleases(key, expired);
        assertThat(claims).extracting(claim -> claim.hold()).containsExactly(a, b);
        provider.unpinRetainedSnapshot("lake", "raw", "a", a.source().snapshot(),
                SnapshotPinOwner.fromId(a.owner()), first.identity());
        // Simulate loss of the exact ACK: the same external effect remains retryable after storage commit.
        assertThat(store.claimSourceReleases(key, expired)).isEqualTo(claims);
        provider.unpinRetainedSnapshot("lake", "raw", "a", a.source().snapshot(),
                SnapshotPinOwner.fromId(a.owner()), first.identity());
        store.acknowledgeSourceRelease(claims.get(0), expired);
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRING);
        assertThat(store.claimSourceReleases(key, expired)).containsExactly(claims.get(1));
        provider.unpinRetainedSnapshot("lake", "raw", "b", b.source().snapshot(),
                SnapshotPinOwner.fromId(b.owner()), second.identity());
        store.acknowledgeSourceRelease(claims.get(1), expired);
        assertThat(store.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
    }

    private static DatasetRetainedSourceAuthority.CandidatePlan inspectLockedCandidate(DataSource db,
            JdbcTrainingDatasetLifecycleStore store, Key key, Intent intent, QuerySession context,
            AuthorizedRelation relation, CatalogRegistry registry, SnapshotPinProvider provider) throws Exception {
        var checked = new ArrayList<String>();
        String manifest = store.inspectSnapshotPlanning(key, intent, NOW, receipt -> {
            receipt.members().forEach(member -> {
                checked.add(member.hold().source().id());
                requireParentLock(db, key);
                validateOwner(provider).accept(member.hold());
            });
            return receipt.manifestSha256();
        });
        assertThat(checked).containsExactly("lake.raw.a", "lake.raw.b");
        var result = DatasetRetainedSourceAuthority.qualificationPlanner(registry).inspectCandidate(store, key, intent, NOW,
                context, relation);
        assertThat(result.manifestSha256()).isEqualTo(manifest);
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT count(*) FROM training_dataset_read_leases WHERE tenant_id=? AND dataset_name=?")) {
            query.setString(1, key.id().tenantId());
            query.setString(2, key.id().datasetName());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isZero();
            }
        }
        return result;
    }

    private static void requireParentLock(DataSource db, Key key) {
        try (var connection = db.getConnection(); var query = connection.prepareStatement(
                "SELECT 1 FROM training_dataset_lifecycle WHERE tenant_id=? AND catalog_name=?"
                        + " AND schema_name=? AND dataset_name=? AND version=? FOR UPDATE NOWAIT")) {
            query.setString(1, key.id().tenantId());
            query.setString(2, key.id().catalogName());
            query.setString(3, key.id().schemaName());
            query.setString(4, key.id().datasetName());
            query.setLong(5, key.version());
            assertThatThrownBy(query::executeQuery).isInstanceOfSatisfying(java.sql.SQLException.class,
                    collision -> assertThat(collision.getSQLState()).isEqualTo("55P03"));
        } catch (java.sql.SQLException failure) {
            throw new AssertionError("Could not inspect real parent lock", failure);
        }
    }

    private static void requireCoverage(DatasetRetainedSourceAuthority.CandidatePlan planning,
            DatasetSourceHold a, DatasetSourceHold b) {
        assertThat(planning.sources().get(a.source().id()).count()).isOne();
        assertThat(planning.sources().get(b.source().id()).count()).isEqualTo(2);
        assertThat(planning.sources().get(a.source().id()).sha256()).isNotEqualTo(
                planning.sources().get(b.source().id()).sha256());
    }

    private static void requireManifestVector(Definition definition, TrainingDatasetVersion logical, Intent intent,
            DatasetSourceHold a, DatasetSourceHold b, String expected) {
        String auth = DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope());
        assertThat(org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.snapshotCandidateManifestSha256(
                definition, logical, intent, auth, List.of(b, a))).isEqualTo(expected);
        var changed = new DatasetSourceHold(b.source(), b.catalogSha256(),
                b.readIdentity() + "-other", b.owner());
        assertThat(org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.snapshotCandidateManifestSha256(
                definition, logical, intent, auth, List.of(a, changed))).isNotEqualTo(expected);
    }

    static final class FixtureCatalog implements CatalogHandle {
        private final CatalogDescriptor descriptor;
        private final java.util.function.Function<ConnectorSession,
                org.pangrova.connector.api.metadata.ConnectorMetadata> metadata;
        private final org.pangrova.connector.api.metadata.ConnectorSplitManager manager;
        private CatalogState state = CatalogState.ACTIVE;

        FixtureCatalog(CatalogDescriptor descriptor, java.util.function.Function<ConnectorSession,
                org.pangrova.connector.api.metadata.ConnectorMetadata> metadata,
                org.pangrova.connector.api.metadata.ConnectorSplitManager manager) {
            this.descriptor = descriptor;
            this.metadata = metadata;
            this.manager = manager;
        }

        @Override public CatalogDescriptor getDescriptor() { return descriptor; }
        @Override public CatalogState getState() { return state; }
        @Override public void setState(CatalogState value) { state = value; }
        @Override public org.pangrova.connector.api.metadata.ConnectorMetadata getMetadata(ConnectorSession session) {
            return metadata.apply(session);
        }
        @Override public org.pangrova.connector.api.metadata.ConnectorSplitManager getSplitManager() { return manager; }
        @Override public org.pangrova.connector.api.data.ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException();
        }
        @Override public CatalogHealthStatus checkHealth() { return CatalogHealthStatus.healthy(); }
        @Override public void shutdown() { }
    }

    private static QuerySession.SnapshotReadFence verifiedFence(SnapshotPinProvider provider, Version version,
            TrainingDatasetVersion logical, List<SourceHoldStatus> durable, AuthorizedRelation relation,
            List<DatasetSourceHold> ordered) {
        var checks = new ArrayList<DatasetSourceHold>();
        var fence = DatasetRetainedSourceAuthority.pinnedFence(version, logical, durable, relation, hold -> {
            checks.add(hold);
            validateOwner(provider).accept(hold);
        });
        assertThat(checks).containsExactlyElementsOf(ordered);
        return fence;
    }

    private static void verifyLostSecondaryOwner(SnapshotPinProvider provider,
            JdbcTrainingDatasetLifecycleStore restarted, Key key, TrainingDatasetVersion logical,
            AuthorizedRelation relation, DatasetSourceHold a, DatasetSourceHold b) {
        var durable = restarted.sourceHolds(key);
        // Connector owner disappearance is not a change to the durable SQL member receipt.
        var source = b.source();
        var name = TrainingDatasetSourceRetention.name(source);
        provider.unpinRetainedSnapshot(name.catalog(), name.schema(), name.table(), source.snapshot(),
                SnapshotPinOwner.fromId(b.owner()), new TableIdentity(source.format(), source.uuid(),
                        source.location(), source.schemaFingerprint()));
        assertThat(restarted.sourceHolds(key)).isEqualTo(durable);
        var reloaded = restarted.find(key).orElseThrow();
        assertThat(reloaded.pinState()).isEqualTo(TrainingDatasetPinState.PINNED);
        var rejectedOwners = new ArrayList<DatasetSourceHold>();
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.pinnedFence(reloaded, logical,
                restarted.sourceHolds(key), relation, hold -> {
                    rejectedOwners.add(hold);
                    validateOwner(provider).accept(hold);
                })).isInstanceOf(org.pangrova.connector.api.exception.SnapshotExpiredException.class);
        assertThat(rejectedOwners).containsExactly(a, b);
        validateOwner(provider).accept(a);
        assertThatThrownBy(() -> validateOwner(provider).accept(b))
                .isInstanceOf(org.pangrova.connector.api.exception.SnapshotExpiredException.class);
        assertThat(restarted.sourceHolds(key)).isEqualTo(durable);
    }

    private static Consumer<DatasetSourceHold> validateOwner(SnapshotPinProvider provider) {
        return hold -> {
            var source = hold.source();
            var name = TrainingDatasetSourceRetention.name(source);
            provider.validateRetainedSnapshot(name.catalog(), name.schema(), name.table(), source.snapshot(),
                    SnapshotPinOwner.fromId(hold.owner()), new TableIdentity(source.format(), source.uuid(),
                            source.location(), source.schemaFingerprint()));
        };
    }

    private static Consumer<DatasetSourceHold> unexpectedOwner() {
        return ignored -> { throw new AssertionError("An inadmissible fence must not consult the connector owner"); };
    }

    private static void verifyEnrolledAuthority(Version candidate, TrainingDatasetVersion persisted,
            List<SourceHoldStatus> enrolled, DatasetSourceHold a, DatasetSourceHold b) {
        var selected = new ArrayList<String>();
        DatasetRetainedSourceAuthority.requireSelect(candidate, persisted, enrolled,
                name -> selected.add(name.toString()));
        assertThat(selected).containsExactly(a.source().id(), b.source().id());
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.requireSelect(candidate, persisted, enrolled,
                name -> {
                    if (name.table().equals("b")) throw new IllegalStateException("second SELECT denied");
                })).hasMessageContaining("second SELECT denied");
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.validate(candidate, persisted, List.of()))
                .hasMessageContaining("no enrolled source holds");
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.validate(candidate, persisted,
                List.of(enrolled.get(0)))).isInstanceOf(IllegalArgumentException.class);
        var wrongOwner = new DatasetSourceHold(b.source(), b.catalogSha256(), b.readIdentity(), "wrong-owner");
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.validate(candidate, persisted,
                List.of(enrolled.get(0), new SourceHoldStatus(wrongOwner, TrainingDatasetPinState.ABSENT))))
                .hasMessageContaining("canonical owner");
    }

    private static void verifyIncompletePlan(Version pinned, TrainingDatasetVersion persisted,
            List<SourceHoldStatus> durable, AuthorizedRelation relation, String sourceId) {
        var incomplete = new AuthorizedRelation(relation.planBytes(), List.of(relation.sources().get(0)),
                relation.outputNames(), relation.outputTypeNames(), relation.effectivePlanDigest(),
                relation.splitIndependent(), relation.sourceSchemas(),
                Map.of(sourceId, relation.observedPolicies().get(sourceId)), relation.stageGraph());
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.pinnedFence(pinned, persisted, durable, incomplete, unexpectedOwner()))
                .hasMessageContaining("read policy differs");
    }

    private static void verifySingle(DataSource db, IcebergMetadata metadata, ConnectorSession session,
            Selected first, AuthorizedRelation relation, CatalogRegistry registry, QuerySession context) {
        var provider = metadata.getRetainedSnapshotPinProvider(session).orElseThrow();
        String name = "single-enrolled";
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", name), 1);
        var schema = DurableTabularExportPlanner.trainingOutputSchema(relation).toByteArray();
        var definition = new Definition(key, first.source(), relation.outputNames(),
                Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema), NOW.plusSeconds(60),
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(name)).id(),
                TrainingDatasetReadStrategy.SNAPSHOT, SHA);
        var hold = new DatasetSourceHold(first.source(), SHA,
                first.selection().sourceIdentity(), definition.pinOwner());
        var logical = logical(key, Map.of(first.source().id(), first.source().snapshot()), relation, SINGLE_SQL);
        var permissions = new ArrayList<>(relation.requireReadPermissions());
        permissions.add(new TablePermission(new QualifiedTableName("lake", "ml", name),
                Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty()));
        var intent = new Intent("owner", new DeferredAuthorizationScope(permissions, Optional.empty()));
        var store = store(db, intent);
        store.createWithSources(logical, definition, List.of(hold), false, NOW);
        var persisted = new JdbcFeatureCatalogStore(db).findTrainingDataset(key.id(), key.version()).orElseThrow();
        store.reservePublication(key, intent, NOW);
        Runnable pin = () -> provider.pinRetainedSnapshot("lake", "raw", "a", hold.source().snapshot(),
                SnapshotPinOwner.fromId(hold.owner()), first.identity());
        store.confirmSourceHold(key, intent, hold, ignored -> pin.run(), NOW);
        assertThatThrownBy(() -> store.snapshotQualifications().recordQualification(key, intent, NOW,
                ignored -> { throw new AssertionError("Ordinary singleton must not inspect private qualification"); }))
                .hasStackTraceContaining("every confirmed source hold");
        assertThat(store.find(key).orElseThrow().definition().privateSingletonQualification()).isFalse();
        String fingerprint = org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.snapshotManifestSha256(
                definition, persisted, intent.principal(),
                DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()), hold.readIdentity());
        var published = store.markSnapshotPublished(key,
                new SnapshotPublication(fingerprint, hold.readIdentity(), NOW), intent, NOW);
        DatasetVersionDescriptionFixture.verify(db, store, registry, context, key,
                TrainingDatasetState.PUBLISHED, List.of(first.source()));
        var members = store.sourceHolds(key);
        assertThat(members).hasSize(1);
        assertThatThrownBy(() -> DatasetRetainedSourceAuthority.pinnedFence(published, persisted,
                List.of(), relation, unexpectedOwner())).hasMessageContaining("no enrolled source holds");
        var checked = new ArrayList<DatasetSourceHold>();
        var fence = DatasetRetainedSourceAuthority.pinnedFence(published, persisted, members, relation, member -> {
            checked.add(member);
            validateOwner(provider).accept(member);
        });
        assertThat(checked).containsExactly(hold);
        assertThat(fence.sourceCount()).isEqualTo(1);
        assertThat(fence.requireSource(first.source().id()).sourceIdentity()).isEqualTo(hold.readIdentity());
        store.retire(key, NOW);
        var expired = NOW.plusSeconds(61);
        var release = store.claimSourceReleases(key, expired).get(0);
        provider.unpinRetainedSnapshot("lake", "raw", "a", hold.source().snapshot(),
                SnapshotPinOwner.fromId(release.hold().owner()), first.identity());
        store.acknowledgeSourceRelease(release, expired);
        assertThat(store.finishRetirement(key, expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
    }

    record Selected(Source source, TableIdentity identity, ConnectorReadSelection selection, String table) {}

    static Selected createSource(HadoopCatalog catalog, IcebergMetadata metadata, ConnectorSession session,
            String name) throws Exception {
        var table = catalog.createTable(TableIdentifier.of("raw", name),
                new org.apache.iceberg.Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
        return selectSource(metadata, session, name, Long.toString(append(table, "fixture", 7L)));
    }

    static long append(Table table, String file, long value) throws Exception {
        var writer = Parquet.<org.apache.iceberg.data.Record>writeData(table.io().newOutputFile(
                        table.location() + "/data/" + file + ".parquet"))
                .schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(PartitionSpec.unpartitioned()).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", value);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        table.refresh();
        return table.currentSnapshot().snapshotId();
    }

    static Selected selectSource(IcebergMetadata metadata, ConnectorSession session,
            String name, String snapshot) {
        var handle = metadata.getTableHandle(session, new SchemaTableName("raw", name));
        var identity = metadata.getTableIdentity(session, handle).orElseThrow();
        var selection = metadata.bindReadWithIdentityCheck(session, handle, handle.withTimeTravelSnapshot(snapshot),
                observed -> assertThat(observed).contains(identity));
        metadata.validateReadBinding(session, selection);
        assertThat(selection.snapshotId().orElseThrow()).isEqualTo(Long.parseLong(snapshot));
        var source = new Source("lake.raw." + name, snapshot,
                identity.format(), identity.formatTableUuid(), identity.location(), identity.schemaFingerprint());
        return new Selected(source, identity, selection, name);
    }

    private static AuthorizedRelation rebind(IcebergMetadata metadata, ConnectorSession session,
            Selected first, Selected second) {
        var a = selectSource(metadata, session, first.table(), first.source().snapshot());
        var b = selectSource(metadata, session, second.table(), second.source().snapshot());
        assertThat(a.selection().sourceIdentity()).isEqualTo(first.selection().sourceIdentity());
        assertThat(b.selection().sourceIdentity()).isEqualTo(second.selection().sourceIdentity());
        return compile(List.of(a, b), JOIN_SQL);
    }

    private static List<Selected> advanceTags(IcebergMetadata metadata, ConnectorSession session,
            Table firstTable, Table secondTable, String step, long firstValue, long secondValue) throws Exception {
        firstTable.refresh();
        long firstNew = append(firstTable, step, firstValue);
        firstTable.manageSnapshots().replaceTag(USER_TAG, firstNew).commit();
        secondTable.refresh();
        long secondNew = append(secondTable, step, secondValue);
        secondTable.manageSnapshots().replaceTag(USER_TAG, secondNew).commit();
        long firstTag = metadata.resolveRefSnapshotId(session, new SchemaTableName("raw", "a"),
                "TAG", USER_TAG).orElseThrow();
        long secondTag = metadata.resolveRefSnapshotId(session, new SchemaTableName("raw", "b"),
                "TAG", USER_TAG).orElseThrow();
        assertThat(firstTag).isEqualTo(firstNew);
        assertThat(secondTag).isEqualTo(secondNew);
        return List.of(selectSource(metadata, session, "a", Long.toString(firstTag)),
                selectSource(metadata, session, "b", Long.toString(secondTag)));
    }

    private static List<String> filesAt(Table table, String snapshot) throws Exception {
        table.refresh();
        var files = new ArrayList<String>();
        try (var selected = table.newScan().useSnapshot(Long.parseLong(snapshot)).planFiles()) {
            for (var task : selected) {
                files.add(task.file().location());
            }
        }
        return files.stream().sorted().toList();
    }

    static AuthorizedRelation compile(List<Selected> members, String sql) {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.plus().add("lake", new AbstractSchema()).add("raw", new AbstractSchema());
        for (var selected : members) {
            schema.add(selected.table(), new AbstractTable() {
                @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                    return factory.builder().add("id", SqlTypeName.BIGINT).build();
                }
            });
        }
        var planner = new PangrovaPlanner(root, List.of("lake", "raw"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var plan = planner.plan(sql).toPlannedQuery();
        var sources = members.stream().map(selected -> new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "raw", selected.table())), Constraint.EMPTY, List.of("id"), Optional.of(selected.selection()))).toList();
        var policy = new PolicySnapshot(Optional.empty(), Map.of("id", Optional.empty()));
        var policies = new java.util.HashMap<String, PolicySnapshot>();
        var schemas = new java.util.HashMap<String, byte[]>();
        members.forEach(member -> {
            policies.put(member.source().id(), policy);
            schemas.put(member.source().id(), org.pangrova.planner.substrait.NativeDatasetSchemaCompiler.compile(
                    member.selection().declaration().metadata().typedColumns()).schema().toByteArray());
        });
        return new AuthorizedRelation(plan.serializeValidated(compiler), sources, plan.columnNames(),
                plan.queryOutputColumnTypeNames(), plan.effectivePlanDigest(), plan.isSplitIndependent(),
                schemas, policies, plan.serializeAuthorizedStageGraph(compiler, 1));
    }

    static TrainingDatasetVersion logical(Key key, Map<String, String> selectors, AuthorizedRelation relation,
            String query) {
        return logical(key, selectors, relation, query, NOW, NOW.plusSeconds(60));
    }

    static TrainingDatasetVersion logical(Key key, Map<String, String> selectors, AuthorizedRelation relation,
            String query, Instant created, Instant retention) {
        var schema = new java.util.LinkedHashMap<String, String>();
        for (int i = 0; i < relation.outputNames().size(); i++) {
            schema.put(relation.outputNames().get(i), relation.outputTypeNames().get(i));
        }
        var lineage = selectors.keySet().stream().sorted().toList();
        String definition = CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of(
                "read_strategy", "SNAPSHOT", "source_query", query, "source_snapshots", selectors,
                "schema", schema, "lineage", lineage, "retention_until_epoch_ms", retention.toEpochMilli()));
        return new TrainingDatasetVersion(key.id(), key.version(), "owner", selectors, Map.of(), null,
                relation.planBytes(), Sha256Digests.sha256Hex(relation.planBytes()), FeatureSplitKind.ALL, 0,
                "{\"kind\":\"ALL\"}", CanonicalJsonMapper.writeValueAsStringUnchecked(schema),
                CanonicalJsonMapper.writeValueAsStringUnchecked(lineage), definition,
                Sha256Digests.sha256Hex(definition), created);
    }

    static JdbcTrainingDatasetLifecycleStore store(DataSource db, Intent intent) {
        return store(db, intent, (c, id, owner, incarnation, fence) -> {
            throw new AssertionError("No public read");
        });
    }

    static JdbcTrainingDatasetLifecycleStore store(DataSource db, Intent intent,
            org.pangrova.persistence.jdbc.api.query.ExecutionTransactionFence executionFence) {
        var authority = new GenerationTransactionAuthority() {
            @Override public AuthorizedDispatch authorize(java.sql.Connection c, String tenant, String job) {
                throw new AssertionError("No generic job");
            }
            @Override public void requireCurrent(java.sql.Connection c, GenerationDispatchSpec spec) {
                throw new AssertionError("No generic dispatch");
            }
            @Override public void requireCurrent(java.sql.Connection c, String tenant, String principal,
                    DeferredAuthorizationScope scope) {
                assertThat(tenant).isEqualTo("tenant-a");
                assertThat(principal).isEqualTo(intent.principal());
                assertThat(scope).isEqualTo(intent.authorizationScope());
            }
        };
        return new JdbcTrainingDatasetLifecycleStore(db, (c, job, dispatch, pages) -> {
            throw new AssertionError("No generic export");
        }, authority, executionFence);
    }
}
