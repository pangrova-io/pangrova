package org.pangrova.testing.integration.catalog;

import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SetRel;
import io.substrait.proto.Type;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetReleaseAction;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Real V242 transactions with original SDK acceptance and independently retained connector owners. */
@Isolated
class PaimonPublicDatasetLifecycleIntegrationTest {
    @TempDir Path directory;

    @Test
    @Timeout(180)
    void mixedPublicVectorKeepsBothMembersUntilEveryReleaseIsAcknowledged() throws Exception {
        var db = MigratedPostgres.create();
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture ->
                verify(db, directory, fixture.wire().endpoint()));
    }

    static void verify(DataSource db, Path directory, String endpoint) throws Exception {
        var descriptors = new PostgresCatalogDeploymentRepository(db);
        var paimon = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://fixture-bucket/warehouse", "metastore", "pangrova",
                        "native.storage.s3.endpoint", endpoint, "native.storage.s3.region", "us-west-1",
                        "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
                        "native.storage.s3.access-key", "fixture", "native.storage.s3.secret-key", "fixture"),
                "", Set.of("tenant"));
        descriptors.saveCatalogDescriptor(paimon);
        var proof = publishPaimon(db, directory, paimon);
        var retained = new JdbcPaimonRetainedPublications(db);
        var warehouse = Files.createDirectory(directory.resolve("iceberg"));
        var ice = new CatalogDescriptor("ice", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("warehouse", warehouse.toUri().toString()), "", Set.of("tenant"));
        descriptors.saveCatalogDescriptor(ice);
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toUri().toString())) {
            var table = appendIceberg(catalog);
            long snapshot = table.currentSnapshot().snapshotId();
            var metadata = new IcebergMetadata(catalog, "ice");
            var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("owner", "ice",
                    "db", "UTC", "en", Map.of(), "tenant", "", "dataset-lifecycle"));
            var read = metadata.discoverRead(session, new SchemaTableName("db", "labels"));
            var selector = ((IcebergTableHandle) read.handle()).withSnapshotId(snapshot);
            var identity = metadata.getTableIdentity(session, selector).orElseThrow();
            var bound = read.binder().bind(session, selector, ignored -> {});
            metadata.validateReadBinding(session, bound);
            var pins = metadata.getIndexSupport().orElseThrow().getSnapshotPinProvider().orElseThrow();
            var key = new Key(new TrainingDatasetId("tenant", "lake", "ml", "mixed_public"), 1);
            var firstOwner = SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(key.toString()));
            var first = new DatasetSourceHold(new Source("ice.db.labels", Long.toString(snapshot), "ICEBERG",
                    identity.formatTableUuid(), identity.location(), identity.schemaFingerprint()), digest(ice),
                    bound.sourceIdentity(), firstOwner.id());
            var secondOwner = SnapshotPinOwner.forTrainingDataset(
                    DatasetSourceHold.ownerDigest(firstOwner.id(), "lake.db.docs"));
            var root = proof.root();
            var second = new DatasetSourceHold(new Source("lake.db.docs", Long.toString(proof.snapshot()), "PAIMON",
                    root.tableUuid().toString(), root.scope().tableRoot(), root.schemaFingerprint()), digest(paimon),
                    proof.reference().readIdentity(), secondOwner.id());
            var members = List.of(first, second);
            var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            var retention = now.plusSeconds(60);
            var output = NamedStruct.newBuilder().addNames("id").setStruct(Type.Struct.newBuilder()
                    .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addTypes(Type.newBuilder()
                            .setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE))))
                    .build();
            var definition = new Definition(key, first.source(), output.getNamesList(),
                    Base64.getEncoder().encodeToString(output.toByteArray()),
                    Sha256Digests.sha256Hex(output.toByteArray()),
                    retention, first.owner(), TrainingDatasetReadStrategy.SNAPSHOT, first.catalogSha256(), false, true);
            var logical = logical(key, members, output, now, retention);
            var intent = new Intent("owner", new DeferredAuthorizationScope(List.of(permission("ice", "db", "labels"),
                    permission("lake", "db", "docs"), new TablePermission(
                            new QualifiedTableName("lake", "ml", "mixed_public"), Set.of(), Privilege.ALTER,
                            AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty()));
            var store = PaimonDatasetReferenceTests.store(db, intent, "tenant");
            assertThat(store.createWithSources(logical, definition, List.of(second, first), false, now).state())
                    .isEqualTo(TrainingDatasetState.DEFINED);
            assertThat(store.reservePublication(key, intent, now).pinState())
                    .isEqualTo(TrainingDatasetPinState.INTENDED);
            assertThat(store.confirmSourceHold(key, intent, first, held -> pins.pinRetainedSnapshot("ice", "db",
                    "labels", held.source().snapshot(), firstOwner, identity), now).pinState())
                    .isEqualTo(TrainingDatasetPinState.INTENDED);
            assertThat(store.confirmSourceHold(key, intent, second,
                    held -> retained.pin(proof, secondOwner), now).pinState())
                    .isEqualTo(TrainingDatasetPinState.PINNED);
            var restarted = PaimonDatasetReferenceTests.store(db, intent, "tenant");
            assertThat(restarted.sourceHolds(key)).containsExactly(
                    new SourceHoldStatus(first, TrainingDatasetPinState.PINNED),
                    new SourceHoldStatus(second, TrainingDatasetPinState.PINNED));
            pins.validateRetainedSnapshot("ice", "db", "labels", first.source().snapshot(), firstOwner, identity);
            assertThat(retained.restore(proof.reference(), secondOwner)).isEqualTo(proof);
            var manifest = TrainingDatasetLifecycleStore.publishedVectorManifest(definition, logical, intent,
                    DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()), members);
            assertThat(restarted.markSnapshotPublished(key, new TrainingDatasetLifecycleStore.SnapshotPublication(
                    manifest, first.readIdentity(), now), intent, now).state())
                    .isEqualTo(TrainingDatasetState.PUBLISHED);
            assertThat(restarted.retire(key, now).state()).isEqualTo(TrainingDatasetState.RETIRING);
            assertThat(restarted.claimSourceReleases(key, now)).isEmpty();
            var claims = restarted.claimSourceReleases(key, retention.plusSeconds(1));
            assertThat(claims).hasSize(2).extracting(TrainingDatasetLifecycleStore.SourceReleaseClaim::action)
                    .containsOnly(TrainingDatasetReleaseAction.UNPIN_CONFIRMED);
            assertThat(claims).extracting(TrainingDatasetLifecycleStore.SourceReleaseClaim::hold)
                    .containsExactly(first, second);
            pins.unpinRetainedSnapshot("ice", "db", "labels", first.source().snapshot(), firstOwner, identity);
            assertThat(restarted.acknowledgeSourceRelease(claims.get(0), retention.plusSeconds(1)).state())
                    .isEqualTo(TrainingDatasetState.RETIRING);
            assertThat(retained.restore(proof.reference(), secondOwner)).isEqualTo(proof);
            var recovered = PaimonDatasetReferenceTests.store(db, intent, "tenant");
            assertThat(recovered.claimSourceReleases(key, retention.plusSeconds(2))).containsExactly(claims.get(1));
            retained.revoke(proof, secondOwner);
            assertThat(recovered.acknowledgeSourceRelease(claims.get(1), retention.plusSeconds(2)).state())
                    .isEqualTo(TrainingDatasetState.RETIRED);
            assertThat(recovered.sourceHolds(key)).extracting(SourceHoldStatus::state)
                    .containsOnly(TrainingDatasetPinState.RELEASED);
            assertThat(pins.getPinnedSnapshots("ice", "db", "labels")).doesNotContain(first.source().snapshot());
            assertThat(recovered.claimSourceReleases(key, retention.plusSeconds(2))).isEmpty();
        }
    }

    private static Table appendIceberg(HadoopCatalog catalog) throws Exception {
        catalog.createNamespace(Namespace.of("db"));
        var schema = new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()));
        var table = catalog.createTable(TableIdentifier.of("db", "labels"), schema);
        var writer = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/labels.parquet"))
                .schema(schema).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var row = GenericRecord.create(schema);
            row.setField("id", 7L);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        return table;
    }

    private static PaimonRetainedPublication publishPaimon(DataSource db, Path directory,
            CatalogDescriptor paimon) throws Exception {
        var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", paimon.incarnationId(),
                paimon.revision()), paimon.provider(), paimon.properties(), paimon.allowedTenants());
        var published = PaimonIssuedWorkerIntegrationTest.publishForSql(db, declaration, "tenant",
                Files.createDirectory(directory.resolve("drafts")));
        assertThat(published.get(0).sdkRows(db)).containsExactly(7L);
        assertThat(published.get(1).sdkRows(db)).containsExactly(7L, 9L);
        return published.get(0).publication();
    }

    private static String digest(CatalogDescriptor descriptor) {
        return Sha256Digests.sha256Hex(CatalogExecutionBindingFactory.from(descriptor).toByteArray());
    }

    private static TablePermission permission(String catalog, String schema, String table) {
        return new TablePermission(new QualifiedTableName(catalog, schema, table), Set.of("id"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(), Map.of("id", Optional.empty())));
    }

    private static TrainingDatasetVersion logical(Key key, List<DatasetSourceHold> holds, NamedStruct schema,
            Instant now, Instant retention) {
        var union = SetRel.newBuilder().setOp(SetRel.SetOp.SET_OP_UNION_ALL);
        for (var hold : holds) {
            union.addInputs(Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                    .setNamedTable(ReadRel.NamedTable.newBuilder()
                            .addAllNames(List.of(hold.source().id().split("\\."))))));
        }
        byte[] plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(Rel.newBuilder().setSet(union)).addAllNames(schema.getNamesList()))).build().toByteArray();
        var snapshots = Map.of(holds.get(0).source().id(), holds.get(0).source().snapshot(),
                holds.get(1).source().id(), holds.get(1).source().snapshot());
        var types = Map.of("id", "BIGINT");
        var lineage = holds.stream().map(hold -> hold.source().id()).toList();
        String definition = CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of("source_query",
                "SELECT id FROM ice.db.labels UNION ALL SELECT id FROM lake.db.docs", "source_snapshots", snapshots,
                "schema", types, "lineage", lineage, "retention_until_epoch_ms", retention.toEpochMilli(),
                "read_strategy", "SNAPSHOT"));
        return new TrainingDatasetVersion(key.id(), key.version(), "owner", snapshots, Map.of(), null,
                plan, Sha256Digests.sha256Hex(plan), FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                CanonicalJsonMapper.writeValueAsStringUnchecked(types),
                CanonicalJsonMapper.writeValueAsStringUnchecked(lineage),
                definition, Sha256Digests.sha256Hex(definition), now);
    }
}
