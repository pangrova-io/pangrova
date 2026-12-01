package org.pangrova.testing.integration.catalog;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.PinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.feature.PaimonDatasetRetainedSource;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogHealthStatus;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Reference;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual V177/V180 persistence reattachment; no public SQL planning or execution is implied. */
final class PaimonDatasetReferenceTests {
    private PaimonDatasetReferenceTests() {}

    static Held enroll(DataSource db, JdbcPaimonRetainedPublications retained, PaimonRetainedPublication proof) {
        var root = proof.root();
        var catalog = openDescriptorRegistry(db);
        try {
            var deployment = RetainedCatalogDeployment.open(catalog, root.deployment().catalog(), root.tenant());
            var name = new QualifiedTableName(root.deployment().catalog(), root.schema(), root.table());
            var source = new Source(name.toString(), Long.toString(proof.snapshot()), "PAIMON",
                    root.tableUuid().toString(), root.scope().tableRoot(), root.schemaFingerprint());
            var key = new Key(new TrainingDatasetId(root.tenant(), name.catalog(), "ml",
                    "paimon_retained_" + UUID.randomUUID().toString().replace("-", "")), proof.snapshot());
            var owner = SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(key.toString()));
            var hold = new DatasetSourceHold(source, deployment.fingerprint(), proof.reference().readIdentity(), owner.id());
            var now = Instant.now();
            var schema = NamedStruct.newBuilder().addNames("id").addNames("region")
                    .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                            .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                                    .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                            .addTypes(Type.newBuilder().setString(Type.String.newBuilder()
                                    .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
            var definition = new Definition(key, source, schema.getNamesList(),
                    Base64.getEncoder().encodeToString(schema.toByteArray()),
                    Sha256Digests.sha256Hex(schema.toByteArray()), now.plusSeconds(600), owner.id(),
                    ReadStrategy.SNAPSHOT, deployment.fingerprint());
            var intent = intent(key, name);
            var store = store(db, intent, root.tenant());
            store.createWithSources(logical(key, hold, name, schema, now, definition.retentionUntil()),
                    definition, List.of(hold), false, now);
            var reserved = store.reservePublication(key, intent, now);
            assertThatThrownBy(() -> PaimonDatasetRetainedSource.restore(reserved, store.sourceHolds(key).get(0),
                    catalog, retained::restore)).isInstanceOf(IllegalStateException.class);
            store.confirmSourceHold(key, intent, hold, member -> retained.pin(proof, owner), now);
            var restarted = store(db, intent, root.tenant());
            var version = restarted.find(key).orElseThrow();
            assertThat(version.state()).isEqualTo(State.PUBLISHING);
            var recovered = restarted.sourceHolds(key).get(0);
            assertThat(recovered).isEqualTo(new SourceHoldStatus(hold, PinState.PINNED));
            var held = new Held(catalog, retained, restarted, version, recovered, proof, owner);
            assertThat(held.restore()).isEqualTo(proof);
            verifyReferenceFailures(held);
            return held;
        } catch (RuntimeException | Error failure) {
            catalog.shutdown();
            throw failure;
        }
    }

    private static void verifyReferenceFailures(Held held) {
        var proof = held.proof();
        var reference = proof.reference();
        var root = proof.root();
        assertThat(Reference.fromReadIdentity(reference.deployment(), reference.tenant(), reference.tableUuid(),
                reference.schema(), reference.table(), reference.tableRoot(), reference.schemaFingerprint(),
                reference.snapshot(), reference.readIdentity())).isEqualTo(reference);
        assertThatThrownBy(() -> held.retained().restore(reference,
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("different dataset owner"))))
                .isInstanceOf(IllegalStateException.class);
        var differentRevision = new Reference(reference.deployment(), reference.tenant(), reference.tableUuid(),
                reference.branch(), reference.schema(), reference.table(), reference.tableRoot(),
                reference.schemaFingerprint(), UUID.randomUUID(), reference.snapshot(), reference.fingerprint());
        assertThatThrownBy(() -> held.retained().restore(differentRevision, held.owner()))
                .isInstanceOf(IllegalStateException.class);
        var differentSource = new Reference(reference.deployment(), reference.tenant(), UUID.randomUUID(),
                reference.branch(), reference.schema(), reference.table(), reference.tableRoot(),
                reference.schemaFingerprint(), reference.revision(), reference.snapshot(), reference.fingerprint());
        assertThatThrownBy(() -> held.retained().restore(differentSource, held.owner()))
                .isInstanceOf(IllegalStateException.class);
        var differentSchema = new Reference(reference.deployment(), reference.tenant(), reference.tableUuid(),
                reference.branch(), reference.schema(), reference.table(), reference.tableRoot(), "different-schema",
                reference.revision(), reference.snapshot(), reference.fingerprint());
        assertThatThrownBy(() -> held.retained().restore(differentSchema, held.owner()))
                .isInstanceOf(IllegalStateException.class);
        var differentRoot = new Reference(reference.deployment(), reference.tenant(), reference.tableUuid(),
                reference.branch(), reference.schema(), reference.table(), reference.tableRoot() + "-different",
                reference.schemaFingerprint(), reference.revision(), reference.snapshot(), reference.fingerprint());
        assertThatThrownBy(() -> held.retained().restore(differentRoot, held.owner()))
                .isInstanceOf(IllegalStateException.class);

        var hold = held.status().hold();
        var oldIdentity = new DatasetSourceHold(hold.source(), hold.catalogSha256(), "unqualified-read", hold.owner());
        assertThatThrownBy(() -> PaimonDatasetRetainedSource.restore(held.version(),
                new SourceHoldStatus(oldIdentity, PinState.PINNED), held.catalog(), held.retained()::restore))
                .isInstanceOf(IllegalArgumentException.class);
        var deploymentToken = new DatasetSourceHold(hold.source(), "0".repeat(64), hold.readIdentity(), hold.owner());
        assertThatThrownBy(() -> PaimonDatasetRetainedSource.restore(held.version(),
                new SourceHoldStatus(deploymentToken, PinState.PINNED), held.catalog(), held.retained()::restore))
                .isInstanceOf(IllegalStateException.class);
        assertThat(reference.tableRoot()).isEqualTo(root.scope().tableRoot());
    }

    private static Intent intent(Key key, QualifiedTableName source) {
        var read = new TablePermission(source, Set.of("id", "region"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                        Map.of("id", Optional.empty(), "region", Optional.empty())));
        var target = new TablePermission(new QualifiedTableName(key.id().catalogName(), key.id().schemaName(),
                key.id().datasetName()), Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty());
        return new Intent("owner", new DeferredAuthorizationScope(List.of(read, target), Optional.empty()));
    }

    private static TrainingDatasetVersion logical(Key key, DatasetSourceHold hold, QualifiedTableName name,
            NamedStruct schema, Instant now, Instant retentionUntil) {
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of(name.catalog(), name.schema(), name.table()))));
        byte[] plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(read).addAllNames(schema.getNamesList()))).build().toByteArray();
        var types = Map.of("id", "BIGINT", "region", "VARCHAR");
        var sources = Map.of(hold.source().id(), hold.source().snapshot());
        var lineage = List.of(hold.source().id());
        String definition = CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of("read_strategy", "SNAPSHOT",
                "source_query", "SELECT id, region FROM " + name, "source_snapshots", sources, "schema", types,
                "lineage", lineage, "retention_until_epoch_ms", retentionUntil.toEpochMilli()));
        return new TrainingDatasetVersion(key.id(), key.version(), "owner", sources, Map.of(), null,
                plan, Sha256Digests.sha256Hex(plan), FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                CanonicalJsonMapper.writeValueAsStringUnchecked(types),
                CanonicalJsonMapper.writeValueAsStringUnchecked(lineage), definition, Sha256Digests.sha256Hex(definition), now);
    }

    private static JdbcTrainingDatasetLifecycleStore store(DataSource db, Intent intent, String tenant) {
        var authority = new GenerationTransactionAuthority() {
            @Override public AuthorizedDispatch authorize(java.sql.Connection c, String t, String job) {
                throw new AssertionError("No generic job");
            }
            @Override public void requireCurrent(java.sql.Connection c, GenerationDispatchSpec spec) {
                throw new AssertionError("No dispatch");
            }
            @Override public void requireCurrent(java.sql.Connection c, String t, String principal,
                    DeferredAuthorizationScope scope) {
                assertThat(t).isEqualTo(tenant);
                assertThat(principal).isEqualTo(intent.principal());
                assertThat(scope).isEqualTo(intent.authorizationScope());
            }
        };
        return new JdbcTrainingDatasetLifecycleStore(db, (c, job, dispatch, pages) -> {
            throw new AssertionError("No export");
        }, authority, (c, id, owner, incarnation, fence) -> { throw new AssertionError("No read execution"); });
    }

    record Held(CatalogRegistry catalog, JdbcPaimonRetainedPublications retained,
            JdbcTrainingDatasetLifecycleStore lifecycle,
            org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version version,
            SourceHoldStatus status, PaimonRetainedPublication proof, SnapshotPinOwner owner) implements AutoCloseable {
        PaimonRetainedPublication restore() {
            return PaimonDatasetRetainedSource.restore(version, status, catalog, retained::restore);
        }
        @Override public void close() { catalog.shutdown(); }
    }

    /** Only a descriptor handle; all data access must use the actual retained SDK fixture. */
    /** Private selected sources must not ask the ordinary connector to list or resolve metadata. */
    static CatalogRegistry openDescriptorRegistry(DataSource db) {
        var registry = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(db)),
                new PostgresCatalogDeploymentRepository(db), DescriptorCatalog::new, null, null);
        try {
            registry.initialize();
            return registry;
        } catch (RuntimeException | Error failure) {
            registry.shutdown();
            throw failure;
        }
    }

    private static final class DescriptorCatalog implements CatalogHandle {
        private final CatalogDescriptor descriptor;
        private CatalogState state;

        private DescriptorCatalog(CatalogDescriptor descriptor) {
            this.descriptor = descriptor;
            state = descriptor.state();
        }

        @Override public CatalogDescriptor getDescriptor() { return descriptor; }
        @Override public CatalogState getState() { return state; }
        @Override public void setState(CatalogState value) { state = value; }
        @Override public ConnectorMetadata getMetadata(ConnectorSession session) { throw new AssertionError("No live metadata"); }
        @Override public ConnectorSplitManager getSplitManager() { throw new AssertionError("No unqualified split"); }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() { throw new AssertionError("No public data route"); }
        @Override public CatalogHealthStatus checkHealth() { return CatalogHealthStatus.healthy(); }
        @Override public void shutdown() { }
    }
}
