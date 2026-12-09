package org.pangrova.persistence.ai.postgresql.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.TrainingDatasetPinState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.DatasetPhysicalLocator;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import org.pangrova.ai.control.enums.DatasetPhysicalLocatorDomain;

class JdbcDatasetPartitionManifestTest extends ContainerTestBase {
    private static final Instant NOW = Instant.parse("2026-09-19T00:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
    private static final String ROOT = "s3://bucket/table";
    private static final String SCOPE = Sha256Digests.sha256Hex("managed-source-scope");
    private static final String MEMBERSHIP = Sha256Digests.sha256Hex("retained-partition-publication");
    private static final String MANIFEST = Sha256Digests.sha256Hex("accepted-manifest");
    private static final String SCHEMA = Sha256Digests.sha256Hex("physical-schema");

    @Test
    void frozenPartitionInventoryReopensThroughTheSameDurableLifecycle() throws Exception {
        verify(MigratedPostgres.create(), () -> {});
    }

    @Test
    void emptyAcceptedPublicationSealsWithoutInventingAPartitionOrReadLease() throws Exception {
        verifyEmpty(MigratedPostgres.create());
    }

    static void verifyEmpty(DataSource db) throws Exception {
        verify(db, () -> {}, 0);
    }

    /** Canonical metadata fixture and real PostgreSQL, not a claim of a linked Native SDK read. */
    static void verify(DataSource db, Runnable upgrade) throws Exception {
        verify(db, upgrade, 513);
    }

    private static void verify(DataSource db, Runnable upgrade, int partitions) throws Exception {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
        String catalogSha = Sha256Digests.sha256Hex(catalog.toByteArray());
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "partition_manifest"), 90);
        var base = JdbcTrainingDatasetLifecycleStoreTest.definition(key);
        var source = new Source("lake.raw.source", "42", "LANCE", "uuid", ROOT, SCHEMA);
        var definition = new Definition(key, source, base.columns(), base.outputSchemaBase64(),
                base.outputSchemaSha256(), base.retentionUntil(),
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("partition-owner")).id(),
                TrainingDatasetReadStrategy.SNAPSHOT, catalogSha);
        String readIdentity = "lance-v1:" + MEMBERSHIP + ":" + MANIFEST;
        var hold = new DatasetSourceHold(source, catalogSha, readIdentity, definition.pinOwner());
        var logical = JdbcTrainingDatasetLifecycleStoreTest.catalogVersion(key.id(), key.version());
        var scope = permissions();
        var intent = new Intent("owner", scope);
        var store = store(db);
        store.createWithSources(logical, definition, List.of(hold), false, NOW);
        store.reservePublication(key, intent, NOW);
        store.confirmSourceHold(key, intent, hold, ignored -> {}, NOW);
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                intent.principal(), DeferredAuthorizationScopeCodec.sha256(scope), hold.readIdentity());
        var version = store.markSnapshotPublished(key, new SnapshotPublication(manifest, readIdentity, NOW), intent, NOW);
        upgrade.run();

        var verifier = new DatasetPhysicalManifest.MemberVerifier(version, SCOPE);
        var accepted = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "instance", 1),
                key.id().tenantId(), source.uuid(), 1, ROOT, 42,
                "_pangrova/prepared/" + MEMBERSHIP + ".manifest", HexFormat.of().parseHex(MANIFEST),
                HexFormat.of().parseHex(SCHEMA), 1024, "V2", MEMBERSHIP, 1, SCOPE);
        // The original source scope is independently observed even for zero descriptor members.
        DatasetPhysicalLocator.requireAcceptedPublication(version, SCOPE, SourceSnapshotCodec.publication(accepted));
        var header = store.sealMembers(key, intent, SCOPE, visitor -> {
            // One accepted manifest, independently identified partitions, shuffled enumeration.
            for (int partition = partitions - 1; partition >= 0; partition--) {
                visitor.accept(verifier.enroll(partition(catalog, accepted, source, partition)));
            }
        }, CLOCK);
        assertThat(header.memberCount()).isEqualTo(partitions);
        var reopened = store(db);
        assertThat(reopened.find(key, intent, NOW)).contains(header);
        var encountered = new HashSet<Long>();
        String previous = "";
        int pages = 0;
        var verification = new DatasetPhysicalManifest.Verification(header, version, logical.normalizedPlanSha256());
        while (partitions > 0) {
            var located = reopened.page(key, intent, header.planSha256(), previous, NOW).orElseThrow();
            verification.accept(located.page());
            pages++;
            for (var member : located.page().members()) {
                var verified = verifier.verify(member);
                var locator = (DatasetPhysicalLocator.ManifestPartition) verified.locator();
                assertThat(verified.descriptor()).isEqualTo(partition(catalog, accepted, source, locator.partitionId()));
                assertThat(DatasetPhysicalManifest.canonical(verified.descriptor()))
                        .isEqualTo(member.split().canonicalSplitBytes());
                assertThat(locator.identity().domain()).isEqualTo(DatasetPhysicalLocatorDomain.MANIFEST_PARTITION);
                assertThat(locator.publication().membershipId()).isEqualTo(MEMBERSHIP);
                assertThat(locator.physicalRows()).isEqualTo(locator.partitionId() + 1);
                assertThat(encountered.add(locator.partitionId())).isTrue();
            }
            if (located.finalPage()) break;
            previous = located.page().lastMemberId();
        }
        assertThat(encountered).hasSize(partitions);
        assertThat(verification.finish()).isEqualTo(pages).isEqualTo(partitions == 0 ? 0 : 3);
        if (partitions == 0) {
            assertThat(reopened.page(key, intent, header.planSha256(), "", NOW)).isEmpty();
        }
        // The partition inventory remains private metadata and retains, but does not replace, the original owner.
        assertThat(reopened.sourceHolds(key)).singleElement().satisfies(member ->
                assertThat(member.state()).isEqualTo(TrainingDatasetPinState.PINNED));
        assertThat(reopened.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.PUBLISHED);
        if (partitions > 0) {
            verifyParallelPages(db, reopened, key, intent, header);
            verifyReadLifetime(db, reopened, definition, intent, manifest);
        }
    }

    /** Independent frozen manifest readers share the same live parent row, but not with a writer. */
    private static void verifyParallelPages(DataSource db, JdbcTrainingDatasetLifecycleStore reopened,
            Key key, Intent intent, DatasetPhysicalManifest.Header header) throws Exception {
        var first = reopened.page(key, intent, header.planSha256(), "", NOW).orElseThrow();
        var second = reopened.page(key, intent, header.planSha256(), first.page().lastMemberId(), NOW)
                .orElseThrow();
        String selected = second.page().members().get(0).memberId();
        var entered = new CountDownLatch(3);
        var release = new CountDownLatch(1);
        // The normal authorization callback is reached inside its own JDBC transaction,
        // after acquiring the parent lifecycle row lock for each independent caller.
        var concurrent = store(db, () -> {
            entered.countDown();
            try {
                if (!release.await(10, TimeUnit.SECONDS)) {
                    throw new AssertionError("Concurrent frozen readers did not reach their shared owner");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
        });
        var readers = Executors.newFixedThreadPool(3);
        try {
            var root = readers.submit(() -> concurrent.find(key, intent, NOW));
            var page = readers.submit(() -> concurrent.page(key, intent, header.planSha256(), "", NOW));
            var point = readers.submit(() -> concurrent.pageContaining(
                    key, intent, header.planSha256(), selected, NOW));
            // All three must hold their real PostgreSQL row locks at the same time.
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(org.junit.jupiter.api.Assertions.assertThrows(SQLException.class,
                    () -> acquireExclusiveOwner(db, key)).getSQLState()).isEqualTo("55P03");
            release.countDown();
            assertThat(root.get(10, TimeUnit.SECONDS)).contains(header);
            assertThat(page.get(10, TimeUnit.SECONDS)).contains(first);
            assertThat(point.get(10, TimeUnit.SECONDS)).contains(second);
            // The existing exclusive lifecycle owner can proceed once those reads finish.
            acquireExclusiveOwner(db, key);
        } finally {
            release.countDown();
            readers.shutdownNow();
            assertThat(readers.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void acquireExclusiveOwner(DataSource db, Key key) throws SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "SELECT version FROM training_dataset_lifecycle" + JdbcTrainingDatasetLifecycleStore.WHERE_KEY
                        + " FOR UPDATE NOWAIT")) {
            JdbcTrainingDatasetLifecycleStore.bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(key.version());
            }
        }
    }

    /** The same original owner and real PostgreSQL execution anchor surround the private page lifecycle. */
    private static void verifyReadLifetime(DataSource db, JdbcTrainingDatasetLifecycleStore store,
            Definition definition, Intent intent, String manifest) {
        var key = definition.key();
        var anchors = new JdbcExecutionAnchorStore(db);
        String readId = "partition-page";
        var anchor = anchors.tryAcquire(readId, "coordinator", "instance", Duration.ofMinutes(5)).orElseThrow();
        var request = TrainingDatasetLifecycleStore.ReadRequest.snapshot(key, manifest, intent.principal(), readId,
                definition.columns(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                NOW.plusSeconds(30));
        assertThat(store.prepareRead(request, intent, NOW).state()).isEqualTo(TrainingDatasetReadState.PREPARING);
        assertThat(store.activateRead(request, NOW)).isTrue();
        assertThat(store.findReadByExecution(readId).orElseThrow().state()).isEqualTo(TrainingDatasetReadState.ACTIVE);
        assertThat(store.requestClose(key.id().tenantId(), readId, intent.principal(), NOW).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.CLOSING);
        assertThat(store.reconcileSnapshotRead(request, NOW)).isFalse();
        assertThat(store.sourceHolds(key)).singleElement().satisfies(member ->
                assertThat(member.state()).isEqualTo(TrainingDatasetPinState.PINNED));
        // This direct store test has no dispatched Worker. Its actual anchor retirement establishes metadata drain.
        assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
        assertThat(store.reconcileSnapshotRead(request, NOW)).isTrue();
        assertThat(store.findReadByExecution(readId).orElseThrow().state()).isEqualTo(TrainingDatasetReadState.DRAINED);
    }

    private static org.pangrova.protocol.v2.DataSplit partition(CatalogExecutionBinding catalog,
            AcceptedSourceSnapshot accepted, Source source, long id) {
        var reference = SourceSnapshotCodec.encode(accepted, catalog);
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                .setScanPartition(ScanPartitionDetail.newBuilder().setAcceptedSnapshot(reference).setPartitionId(id)
                        .setPhysicalRows(id + 1).setManifestSha256(reference.getManifestSha256())
                        .setPhysicalSchemaSha256(reference.getPhysicalSchemaSha256())).build();
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "lance", source.id(), source.snapshot(), source.uuid() + ":" + source.snapshot() + ":" + id,
                ROOT, 0, 0, Map.of(), detail)).toBuilder().setCatalog(catalog).build();
    }

    private static DeferredAuthorizationScope permissions() {
        return new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of("id"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED, new PolicySnapshot(Optional.empty(),
                Map.of("id", Optional.empty()))), new TablePermission(
                    new QualifiedTableName("lake", "ml", "partition_manifest"), Set.of(), Privilege.ALTER,
                AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
    }

    private static JdbcTrainingDatasetLifecycleStore store(DataSource db) {
        return store(db, () -> {});
    }

    private static JdbcTrainingDatasetLifecycleStore store(DataSource db, Runnable onAuthorize) {
        var authority = new GenerationTransactionAuthority() {
            @Override
            public AuthorizedDispatch authorize(Connection connection, String tenant, String job) {
                throw new AssertionError("No generic job");
            }

            @Override
            public void requireCurrent(Connection connection, GenerationDispatchSpec spec) {
                throw new AssertionError("No dispatch");
            }

            @Override
            public void requireCurrent(Connection connection, String tenant, String principal,
                    DeferredAuthorizationScope scope) {
                assertThat(tenant).isEqualTo("tenant-a");
                assertThat(principal).isEqualTo("owner");
                onAuthorize.run();
            }
        };
        return new JdbcTrainingDatasetLifecycleStore(db, (connection, job, dispatch, pages) -> {
            throw new AssertionError("No export");
        }, authority, new JdbcExecutionTransactionFence());
    }
}
