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
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import java.sql.Connection;
import java.util.UUID;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    @Test
    @Timeout(180)
    void historicalGenerationHoldsItsExactAcceptedSdkOutput() throws Exception {
        var db = MigratedPostgres.create();
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture ->
                verifyGeneration(db, directory, fixture.wire().endpoint()));
    }

    static void verifyGeneration(DataSource db, Path directory, String endpoint) throws Exception {
        var descriptor = descriptor(endpoint, StorageType.S3, CatalogDeploymentUse.SERVING);
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var proof = publishPaimon(db, directory, descriptor).publication();
        verifyGenerationOutput(db, descriptor, proof);
    }

    @Test
    @Timeout(180)
    void privateOssSnapshotKeepsItsOriginalMemberUntilRetirementAcknowledgement() throws Exception {
        var db = MigratedPostgres.create();
        OssSdkWireFixture.exerciseDefaultTrust(directory, "paimon-dataset-oss", fixture -> {
            verifyPrivateOss(db, directory, fixture);
            assertThat(fixture.wire().requests()).anyMatch(request -> "PUT".equals(request.method()));
            assertThat(fixture.wire().requests()).anyMatch(request ->
                    "GET".equals(request.method()) && request.query() != null
                            && request.query().startsWith("versionId="));
        });
    }

    static void verifyPrivateOss(DataSource db, Path directory, OssSdkWireFixture.Session fixture) throws Exception {
        var paimon = descriptor(fixture.wire().endpoint(), StorageType.OSS,
                CatalogDeploymentUse.PRIVATE_RETAINED_METADATA);
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(paimon);
        var published = publishPaimon(db, directory, paimon);
        var proof = published.publication();
        var retained = new JdbcPaimonRetainedPublications(db);
        var root = proof.root();
        var key = new Key(new TrainingDatasetId("tenant", "lake", "ml", "private_oss"), 1);
        var owner = SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(key.toString()));
        var hold = new DatasetSourceHold(new Source("lake.db.docs", Long.toString(proof.snapshot()), "PAIMON",
                root.tableUuid().toString(), root.scope().tableRoot(), root.schemaFingerprint()), digest(paimon),
                proof.reference().readIdentity(), owner.id());
        var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var retention = now.plusSeconds(60);
        var output = outputSchema();
        var definition = new Definition(key, hold.source(), output.getNamesList(),
                Base64.getEncoder().encodeToString(output.toByteArray()), Sha256Digests.sha256Hex(output.toByteArray()),
                retention, hold.owner(), TrainingDatasetReadStrategy.SNAPSHOT, hold.catalogSha256(), true, false);
        var members = List.of(hold);
        var logical = logical(key, members, output, now, retention);
        var intent = new Intent("owner", new DeferredAuthorizationScope(List.of(permission("lake", "db", "docs"),
                new TablePermission(new QualifiedTableName("lake", "ml", "private_oss"), Set.of(), Privilege.ALTER,
                        AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty()));
        var store = PaimonDatasetReferenceTests.store(db, intent, "tenant");
        assertThat(store.createWithSources(logical, definition, members, false, now).state())
                .isEqualTo(TrainingDatasetState.DEFINED);
        assertThat(store.reservePublication(key, intent, now).pinState()).isEqualTo(TrainingDatasetPinState.INTENDED);
        assertThat(store.confirmSourceHold(key, intent, hold, held -> retained.pin(proof, owner), now).pinState())
                .isEqualTo(TrainingDatasetPinState.PINNED);
        var restarted = PaimonDatasetReferenceTests.store(db, intent, "tenant");
        assertThat(restarted.sourceHolds(key)).containsExactly(new SourceHoldStatus(hold, TrainingDatasetPinState.PINNED));
        assertThat(retained.restore(proof.reference(), owner)).isEqualTo(proof);
        assertThat(published.sdkRows(db, owner)).containsExactly(7L);
        var independentOwner = SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex(
                new Key(new TrainingDatasetId("tenant", "lake", "ml", "independent_oss"), 1).toString()));
        assertThatThrownBy(() -> retained.restore(proof.reference(), independentOwner))
                .hasMessageContaining("belongs to another publication");
        retained.pin(proof, independentOwner);
        String manifest = restarted.inspectSnapshotPlanning(key, intent, now, receipt -> {
            assertThat(receipt.members()).containsExactly(new SourceHoldStatus(hold, TrainingDatasetPinState.PINNED));
            assertThat(receipt.version().readManifestSha256()).isEmpty();
            return receipt.manifestSha256();
        });
        assertThat(manifest).isEqualTo(TrainingDatasetLifecycleStore.snapshotCandidateManifestSha256(
                definition, logical, intent, DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()), members));
        assertThat(restarted.retire(key, now).state()).isEqualTo(TrainingDatasetState.RETIRING);
        assertThat(restarted.claimSourceReleases(key, now)).isEmpty();
        var claim = restarted.claimSourceReleases(key, retention.plusSeconds(1)).get(0);
        assertThat(claim.hold()).isEqualTo(hold);
        assertThat(claim.action()).isEqualTo(TrainingDatasetReleaseAction.UNPIN_CONFIRMED);
        var recovered = PaimonDatasetReferenceTests.store(db, intent, "tenant");
        assertThat(recovered.claimSourceReleases(key, retention.plusSeconds(2))).containsExactly(claim);
        retained.revoke(proof, owner);
        assertThat(recovered.acknowledgeSourceRelease(claim, retention.plusSeconds(2)).state())
                .isEqualTo(TrainingDatasetState.RETIRED);
        assertThatThrownBy(() -> retained.restore(proof.reference(), owner))
                .hasMessageContaining("terminally revoked");
        assertThatThrownBy(() -> retained.pin(proof, owner)).hasMessageContaining("terminally revoked");
        assertThat(retained.restore(proof.reference(), independentOwner)).isEqualTo(proof);
        verifyOriginalOssMemberAfterOtherOwnerRelease(db, fixture, published, owner, independentOwner);
        retained.revoke(proof, independentOwner);
        assertThat(recovered.sourceHolds(key)).containsExactly(new SourceHoldStatus(hold, TrainingDatasetPinState.RELEASED));
        assertThat(recovered.claimSourceReleases(key, retention.plusSeconds(2))).isEmpty();
    }

    private static void verifyOriginalOssMemberAfterOtherOwnerRelease(DataSource db,
            OssSdkWireFixture.Session fixture, PaimonIssuedWorkerIntegrationTest.Published accepted,
            SnapshotPinOwner retiredOwner, SnapshotPinOwner liveOwner) throws Exception {
        var proof = accepted.publication();
        String root = proof.root().scope().tableRoot();
        var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.protocol.source.ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                StorageType.OSS, root, fixture.wire().endpoint(), "cn-hangzhou",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "true"));
        var members = new JdbcPaimonRetainedPublications(db).members(proof, liveOwner, 0, 256);
        String key = accepted.key();
        var historical = members.stream()
                .filter(member -> java.net.URI.create(member.uri()).getRawPath().equals("/" + key))
                .findFirst().orElseThrow();
        var revision = new org.pangrova.common.file.ExactObjectRevision(StorageType.OSS,
                location.revisionScopeSha256(), key, historical.version(), historical.bytes());
        var replacement = new byte[Math.toIntExact(historical.bytes())];
        var path = "/" + location.profile().bucket() + "/" + key;
        String currentVersion;
        try (var provider = fixture.provider()) {
            var store = provider.accessor(location.profile());
            currentVersion = store.put(location, location.requireRevisionPath(StorageType.OSS, revision),
                    new java.io.ByteArrayInputStream(replacement), replacement.length, "application/octet-stream")
                    .immutableVersionId();
        }
        assertThat(currentVersion).isNotBlank().isNotEqualTo(historical.version());
        assertThat(fixture.wire().currentObjects()).anySatisfy(row -> {
            assertThat(row.path()).isEqualTo(path);
            assertThat(row.version()).isEqualTo(currentVersion);
        });
        var before = fixture.wire().requests().size();
        assertThatThrownBy(() -> accepted.sdkRows(db, retiredOwner)).hasMessageContaining("terminally revoked");
        assertThat(fixture.wire().requests()).hasSize(before);
        assertThat(accepted.sdkRows(db, liveOwner)).containsExactly(7L);
        var reads = fixture.wire().requests().subList(before, fixture.wire().requests().size());
        assertThat(reads).anySatisfy(request -> {
            assertThat(request.path()).isEqualTo(path);
            assertThat(request.method()).isEqualTo("GET");
            assertThat(request.query()).isEqualTo("versionId=" + historical.version());
        });
        assertThat(reads).allSatisfy(request -> {
            assertThat(request.method()).isIn("HEAD", "GET");
            assertThat(request.query()).startsWith("versionId=").isNotEqualTo("versionId=" + currentVersion);
        });
    }

    private static CatalogDescriptor descriptor(String endpoint, StorageType storageType, CatalogDeploymentUse use) {
        String provider = storageType.name().toLowerCase(java.util.Locale.ROOT);
        String prefix = "native.storage." + provider + ".";
        return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", provider + "://fixture-bucket/warehouse", "metastore", "pangrova",
                        prefix + "endpoint", endpoint, prefix + "region",
                        storageType == StorageType.OSS ? "cn-hangzhou" : "us-west-1",
                        prefix + "path-style-access", "true", prefix + "tls-enabled", "true",
                        prefix + "access-key", "fixture", prefix + "secret-key", "fixture"),
                "", Set.of("tenant"), java.util.UUID.randomUUID().toString(), 1, use);
    }

    static void verify(DataSource db, Path directory, String endpoint) throws Exception {
        var descriptors = new PostgresCatalogDeploymentRepository(db);
        var paimon = descriptor(endpoint, StorageType.S3, CatalogDeploymentUse.SERVING);
        descriptors.saveCatalogDescriptor(paimon);
        var proof = publishPaimon(db, directory, paimon).publication();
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
            var pins = metadata.getScopedIndexSupport(session).orElseThrow().getSnapshotPinProvider().orElseThrow();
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
            var output = outputSchema();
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

    private static NamedStruct outputSchema() {
        return NamedStruct.newBuilder().addNames("id").setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addTypes(Type.newBuilder()
                        .setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE))))
                .build();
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

    private static void verifyGenerationOutput(DataSource db, CatalogDescriptor descriptor,
            PaimonRetainedPublication old) {
        // The actual accepted SDK publication is already historical; its producing digest and version are unchanged.
        var source = new JdbcManagedSourceCatalog(db, old.root().deployment(), ignored -> {
            throw new AssertionError("Metadata retention requires no new execution owner");
        }, (c, execution, owner, incarnation, fence) -> {
            throw new AssertionError("Metadata retention creates no mutation grant");
        }, new CurrentModelAuthority() {
            @Override public List<ModelSnapshot> observe(Connection c, String user, Set<String> names) {
                throw new AssertionError();
            }
            @Override public void requireCurrent(Connection c, String user, List<ModelSnapshot> expected) {
                throw new AssertionError();
            }
        }, (c, user, scope) -> { throw new AssertionError(); });
        var connector = new PaimonConnectorFactory().create(descriptor.name(), descriptor.properties(),
                new ConnectorContext() {
                    @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
                        return Optional.empty();
                    }
                    @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() {
                        return Optional.of(source);
                    }
                });
        try {
            var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("owner", "lake",
                    old.root().schema(), "UTC", "en", Map.of(), "tenant", "", "generation-retention"));
            var name = new SchemaTableName(old.root().schema(), old.root().table());
            var metadata = connector.getMetadata(session);
            var hold = metadata.generationOutputRetention(session).orElseThrow();
            var owner = SnapshotPinOwner.forMaterializationGeneration(UUID.randomUUID(), UUID.randomUUID());
            var receipt = new RetainedGenerationOutput.Receipt(name, old.snapshot(), old.fingerprint(),
                    old.requestSha256(), owner);
            hold.acquire(receipt);
            hold.acquire(receipt);
            var selection = hold.restore(receipt).orElseThrow();
            assertThat(selection.version()).isEqualTo(old.snapshot());
            assertThat(selection.readIdentity()).isEqualTo(old.reference().readIdentity());
            var selected = metadata.getTableHandle(session, name).withTimeTravelSnapshot(Long.toString(old.snapshot()));
            hold.requireSelection(receipt, metadata.bindRead(session, selected));
            hold.release(receipt);
            hold.release(receipt);
            assertThat(hold.restore(receipt)).isEmpty();
        } finally {
            connector.shutdown();
        }
    }

    private static PaimonIssuedWorkerIntegrationTest.Published publishPaimon(DataSource db, Path directory,
            CatalogDescriptor paimon) throws Exception {
        var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", paimon.incarnationId(),
                paimon.revision()), paimon.provider(), paimon.properties(), paimon.allowedTenants());
        var published = PaimonIssuedWorkerIntegrationTest.publishForSql(db, declaration, "tenant",
                Files.createDirectory(directory.resolve("drafts")));
        assertThat(published.get(0).sdkRows(db)).containsExactly(7L);
        assertThat(published.get(1).sdkRows(db)).containsExactly(7L, 9L);
        return published.get(0);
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
        var reads = holds.stream().map(hold -> Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of(hold.source().id().split("\\.")))))
                .build()).toList();
        var input = reads.size() == 1 ? reads.get(0) : Rel.newBuilder()
                .setSet(SetRel.newBuilder().setOp(SetRel.SetOp.SET_OP_UNION_ALL).addAllInputs(reads)).build();
        byte[] plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(input).addAllNames(schema.getNamesList()))).build().toByteArray();
        var snapshots = new java.util.TreeMap<String, String>();
        holds.forEach(hold -> snapshots.put(hold.source().id(), hold.source().snapshot()));
        var types = Map.of("id", "BIGINT");
        var lineage = holds.stream().map(hold -> hold.source().id()).toList();
        String definition = CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of("source_query",
                String.join(" UNION ALL ", holds.stream().map(hold -> "SELECT id FROM " + hold.source().id()).toList()),
                "source_snapshots", snapshots,
                "schema", types, "lineage", lineage, "retention_until_epoch_ms", retention.toEpochMilli(),
                "read_strategy", "SNAPSHOT"));
        return new TrainingDatasetVersion(key.id(), key.version(), "owner", snapshots, Map.of(), null,
                plan, Sha256Digests.sha256Hex(plan), FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                CanonicalJsonMapper.writeValueAsStringUnchecked(types),
                CanonicalJsonMapper.writeValueAsStringUnchecked(lineage),
                definition, Sha256Digests.sha256Hex(definition), now);
    }
}
