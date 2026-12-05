package org.pangrova.connector.lance;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL catalog CAS, exact SDK candidates, retained identity and concurrent acceptance tests. */
class LanceCatalogStoreTest extends ContainerTestBase {
    @TempDir Path warehouse;
    private LanceManagedSourceFixture fixture;
    private LanceCatalogStore store;
    private String catalog;

    @BeforeEach void setUp() {
        catalog = "catalog_" + UUID.randomUUID();
        fixture = new LanceManagedSourceFixture(catalog, warehouse);
        store = fixture.store();
        store.createSchema(catalog, "tenant-a", "db");
    }

    @Test
    void persistsEmptySchemaWithoutLeakingItToAnotherTenant() {
        String schema = "empty_" + UUID.randomUUID();
        store.createSchema(catalog, "tenant-a", schema);
        assertThat(store.listSchemas(catalog, "tenant-a")).contains(schema);
        assertThat(store.listSchemas(catalog, "tenant-b")).doesNotContain(schema);
        var restarted = new LanceManagedSourceFixture(catalog, warehouse).store();
        assertThat(restarted.listSchemas(catalog, "tenant-a")).contains(schema);
        assertThatThrownBy(() -> store.createSchema(catalog, "tenant-a", " ")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void persistentDirectoryIsTenantIsolatedAndPinnedHandleKeepsOldVersion() throws Exception {
        var prepared = prepare("isolated", "isolated", LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 1, 2);
        var table = prepared.allocation().output().table();
        assertThat(store.load(table.catalog(), "tenant-b", table.table())).isNull();
        prepared.accept();
        var restarted = new LanceManagedSourceFixture(catalog, warehouse).store();
        var visible = restarted.load(table.catalog(), table.tenantId(), table.table());
        assertThat(visible.version()).isEqualTo(1);
        assertThat(visible.rowCount()).isEqualTo(2);
        assertThat(table.version()).isZero();
    }

    @Test
    void sameCommitReplayIsIdempotentAndChangedManifestIsRejected() throws Exception {
        var prepared = prepare("replay", "replay", LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 1, 2, 3);
        assertThat(prepared.pages()).hasSize(1);
        var publication = fixture.registerObjects(prepared.allocation().executionId(), prepared.pages().get(0));
        var accepted = fixture.acceptRegistered(prepared.allocation().executionId(), publication);
        assertThat(fixture.acceptRegistered(prepared.allocation().executionId(), publication)).isEqualTo(accepted);
        var table = prepared.allocation().output().table();
        assertThat(store.load(table.catalog(), table.tenantId(), table.table()).revision()).isEqualTo(2);
        byte[] changed = accepted.getManifestSha256().getDigest().toByteArray();
        changed[0] ^= 1;
        var changedReference = accepted.toBuilder().setManifestSha256(Checksum.newBuilder()
                .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(com.google.protobuf.ByteString.copyFrom(changed))).build();
        var conflicting = new PreparedSourcePublication(SourceSnapshotCodec.decode(changedReference, fixture.catalog()),
                publication.rows(), publication.objectsCount(), publication.objectsSha256(), publication.inheritedMembership());
        assertThatThrownBy(() -> fixture.acceptRegistered(prepared.allocation().executionId(), conflicting))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("replay differs");
        assertThat(fixture.reference(table.datasetUri(), 0)).isEqualTo(accepted);
    }

    @Test
    void historicalPublicationRetainsExactSchemaRowsAndNativeDigestAcrossRestart() throws Exception {
        var prepared = prepare("history", "history-first", LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 1, 2);
        var initial = prepared.allocation().output().table();
        var firstRef = prepared.accept();
        byte[] firstDigest = firstRef.getManifestSha256().getDigest().toByteArray();
        var first = store.load(initial.catalog(), initial.tenantId(), initial.table());
        var secondPrepared = prepare("history", "history-second", LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND, 1, 3, 4, 5);
        secondPrepared.accept();
        var current = store.load(initial.catalog(), initial.tenantId(), initial.table());
        var selector = (LanceTableHandle) current.withTimeTravelSnapshot("1");
        assertThat(selector).isNotSameAs(current);
        var restarted = new LanceManagedSourceFixture(catalog, warehouse).store();
        var historical = restarted.loadSnapshot(selector);
        assertThat(historical.table().version()).isEqualTo(1);
        assertThat(historical.table().rowCount()).isEqualTo(2);
        assertThat(historical.table().columns()).containsExactlyElementsOf(initial.columns());
        assertThat(historical.manifestDigest()).containsExactly(firstDigest);
        assertThat(current.rowCount()).isEqualTo(5);
        byte originalByte = firstDigest[0];
        firstDigest[0] ^= 1;
        assertThat(historical.manifestDigest()[0]).isEqualTo(originalByte);
        assertThat(first.version()).isEqualTo(1);
        assertThatThrownBy(() -> restarted.loadSnapshot((LanceTableHandle) current.withTimeTravelSnapshot("3")))
                .hasMessageContaining("Selected source version is not visible");
        assertThatThrownBy(() -> current.withTimeTravelSnapshot("0")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> current.withTimeTravelSnapshot("-1")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LanceSnapshotResolver(() -> restarted, Optional.empty(), catalog, warehouse.toString())
                .resolve(LanceSplitManagerTest.session("tenant-a"), selector)).hasMessageContaining("requires Native control");
        assertThatThrownBy(() -> new LanceSnapshotResolver(() -> restarted, Optional.empty(), catalog, warehouse.toString())
                .resolve(LanceSplitManagerTest.session("tenant-b"), selector)).isInstanceOf(SecurityException.class);
    }

    @Test
    void durableRetentionFencesExactHistoricalOwnerAndCannotResurrectReleasedPin() throws Exception {
        var prepared = prepare("retained", "retained-first",
                LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 1, 2);
        var initial = prepared.allocation().output().table();
        var first = prepared.accept();
        var historical = store.load(initial.catalog(), initial.tenantId(), initial.table());
        var key = LanceCatalogStore.state(historical).key();
        var identity = new org.pangrova.connector.api.metadata.table.TableIdentity("LANCE",
                historical.tableId(), historical.datasetUri(), LanceTableHandle.hex(historical.schemaFence()));
        var owner = org.pangrova.connector.api.index.SnapshotPinOwner.forTrainingDataset("a".repeat(64));
        var other = org.pangrova.connector.api.index.SnapshotPinOwner.forTrainingDataset("b".repeat(64));
        var authority = fixture.authority();
        assertThat(authority.pinRetainedSnapshot(key, 1, identity, owner).reference().membershipId())
                .isEqualTo(first.getMembershipId());
        assertThat(authority.pinRetainedSnapshot(key, 1, identity, owner).reference().membershipId())
                .isEqualTo(first.getMembershipId());
        prepare("retained", "retained-second", LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND, 1, 3).accept();
        var restarted = new LanceManagedSourceFixture(catalog, warehouse);
        assertThat(restarted.authority().validateRetainedSnapshot(key, 1, identity, owner).table().rows())
                .isEqualTo(2);
        assertThatThrownBy(() -> authority.validateRetainedSnapshot(key, 1, identity, other))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> authority.pinRetainedSnapshot(key, 9, identity, owner))
                .isInstanceOf(IllegalStateException.class);
        var wrongSchema = new org.pangrova.connector.api.metadata.table.TableIdentity("LANCE",
                historical.tableId(), historical.datasetUri(), "ff".repeat(32));
        assertThatThrownBy(() -> authority.pinRetainedSnapshot(key, 1, wrongSchema, owner))
                .isInstanceOf(IllegalStateException.class);
        store.drop(store.load(initial.catalog(), initial.tenantId(), initial.table()));
        assertThatThrownBy(() -> authority.validateRetainedSnapshot(key, 1, identity, owner))
                .isInstanceOf(IllegalStateException.class);
        authority.unpinRetainedSnapshot(key, 1, identity, owner);
        authority.unpinRetainedSnapshot(key, 1, identity, owner);
        var replacement = new LanceTableHandle(historical.catalog(), historical.tenantId(), historical.table(),
                UUID.randomUUID().toString(), historical.datasetUri(), historical.columns(), historical.properties(),
                historical.schemaFence(), 0, 1, 0);
        store.create(replacement);
        assertThatThrownBy(() -> authority.pinRetainedSnapshot(key, 1, identity, owner))
                .isInstanceOf(IllegalStateException.class);
        try (var connection = fixture.dataSource().getConnection();
             var statement = connection.prepareStatement(
                     "SELECT count(*),count(released_at) FROM managed_source_retained_snapshot_pins "
                             + "WHERE fingerprint=?")) {
            statement.setString(1, first.getMembershipId());
            try (var result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getLong(1)).isEqualTo(1);
                assertThat(result.getLong(2)).isEqualTo(1);
            }
        }
    }

    @Test
    void revocationBeforeDelayedAcquisitionIsTerminalAcrossRestart() throws Exception {
        var prepared = prepare("unconfirmed", "revoke-first",
                LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 1, 2);
        var base = prepared.allocation().output().table();
        prepared.accept();
        var visible = store.load(base.catalog(), base.tenantId(), base.table());
        var key = LanceCatalogStore.state(visible).key();
        var identity = visible.tableIdentity().orElseThrow();
        var owner = org.pangrova.connector.api.index.SnapshotPinOwner.forTrainingDataset("c".repeat(64));
        fixture.authority().unpinRetainedSnapshot(key, 1, identity, owner);
        var restarted = new LanceManagedSourceFixture(catalog, warehouse).authority();
        assertThatThrownBy(() -> restarted.pinRetainedSnapshot(key, 1, identity, owner))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("no active pin");
        assertThatThrownBy(() -> restarted.validateRetainedSnapshot(key, 1, identity, owner))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void acceptedInsertProofUsesImmutableRedoAndExactHistoricalRowDelta() throws Exception {
        var first = prepare("stage-proof", "proof-create", LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 1, 2);
        var initial = first.allocation().output().table();
        first.accept();
        var append = prepare("stage-proof", "proof-append", LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND, 1, 3, 4, 5);
        var accepted = append.accept();
        prepare("stage-proof", "proof-later", LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND, 2, 6).accept();
        var key = LanceCatalogStore.state(initial).key();
        var deployment = fixture.authority().deployment();
        var expected = new org.pangrova.persistence.catalog.postgresql.source.JdbcAcceptedSourceWriteProof.Expectation(
                deployment, key, initial.tableId(), append.allocation().executionId(), accepted.getMembershipId(), 1);
        try (var connection = fixture.dataSource().getConnection()) {
            connection.setAutoCommit(false);
            var current = org.pangrova.persistence.catalog.postgresql.source.JdbcAcceptedSourceWriteProof
                    .captureCurrentBase(connection, deployment, key, initial.tableId());
            assertThat(current.version()).isEqualTo(3);
            var proof = org.pangrova.persistence.catalog.postgresql.source.JdbcAcceptedSourceWriteProof
                    .requireCommitted(connection, expected);
            assertThat(proof.rowsWritten()).isEqualTo(3);
            assertThat(proof.publication().version()).isEqualTo(2);
            assertThat(proof.publication().manifestSha256())
                    .containsExactly(accepted.getManifestSha256().getDigest().toByteArray());
            var wrongBase = new org.pangrova.persistence.catalog.postgresql.source.JdbcAcceptedSourceWriteProof.Expectation(
                    deployment, key, initial.tableId(), append.allocation().executionId(), accepted.getMembershipId(), 0);
            assertThatThrownBy(() -> org.pangrova.persistence.catalog.postgresql.source.JdbcAcceptedSourceWriteProof
                    .requireCommitted(connection, wrongBase)).isInstanceOf(IllegalStateException.class);
            connection.rollback();
        }
    }

    @Test
    void concurrentPublicationsFromOneBaseHaveExactlyOneWinner() throws Exception {
        var left = prepare("concurrent", "left", LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 1);
        var right = prepare("concurrent", "right", LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 2);
        var leftPublication = fixture.registerObjects(left.allocation().executionId(), left.pages().get(0));
        var rightPublication = fixture.registerObjects(right.allocation().executionId(), right.pages().get(0));
        var executor = ManagedExecutorFactory.newFixedThreadPool("lance-catalog-cas-test", 2);
        AtomicInteger winners = new AtomicInteger();
        AtomicInteger conflicts = new AtomicInteger();
        try {
            var first = executor.submit(() -> publish(left.allocation().executionId(), leftPublication, winners, conflicts));
            var second = executor.submit(() -> publish(right.allocation().executionId(), rightPublication, winners, conflicts));
            first.get(30, TimeUnit.SECONDS);
            second.get(30, TimeUnit.SECONDS);
            assertThat(winners).hasValue(1);
            assertThat(conflicts).hasValue(1);
            var table = left.allocation().output().table();
            assertThat(store.load(table.catalog(), table.tenantId(), table.table()).version()).isEqualTo(1);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void droppedAndRecreatedTableCannotAcceptOldIncarnation() throws Exception {
        var prepared = prepare("recreated", "recreated", LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 1);
        var old = prepared.allocation().output().table();
        var publication = fixture.registerObjects(prepared.allocation().executionId(), prepared.pages().get(0));
        store.drop(old);
        var replacement = new LanceTableHandle(old.catalog(), old.tenantId(), old.table(), UUID.randomUUID().toString(),
                old.datasetUri(), old.columns(), Map.of(), old.schemaFence(), 0, 1, 0);
        store.create(replacement);
        assertThatThrownBy(() -> fixture.acceptRegistered(prepared.allocation().executionId(), publication))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("changed generation");
        assertThat(store.load(replacement.catalog(), replacement.tenantId(), replacement.table()).tableId())
                .isEqualTo(replacement.tableId());
    }

    @Test
    void oneRowPagesStillReadEverySchemaAndTableExactlyOnce() {
        store.createSchema(catalog, "tenant-a", "paged");
        var column = new LanceColumn("id", PangrovaType.BIGINT,
                PangrovaTypeConverter.toType(PangrovaType.BIGINT).getTypeSignature());
        for (String table : List.of("t1", "t2", "t3")) {
            store.create(new LanceTableHandle(catalog, "tenant-a", new SchemaTableName("paged", table),
                    UUID.randomUUID().toString(), warehouse.resolve("paged/" + table + ".lance").toString(),
                    List.of(column), Map.of(), new byte[32], 0, 1, 0));
        }
        var paged = new LanceCatalogStore(fixture.authority(), 1);
        assertThat(paged.listSchemas(catalog, "tenant-a")).containsExactly("db", "paged");
        assertThat(paged.listSchemas(catalog, "tenant-b")).isEmpty();
        assertThat(paged.schemaExists(catalog, "tenant-a", "paged")).isTrue();
        assertThat(paged.schemaExists(catalog, "tenant-a", "absent")).isFalse();
        assertThat(paged.schemaExists(catalog, "tenant-b", "paged")).isFalse();
        var expected = List.of(new SchemaTableName("paged", "t1"), new SchemaTableName("paged", "t2"),
                new SchemaTableName("paged", "t3"));
        assertThat(paged.list(catalog, "tenant-a", Optional.of("paged"))).containsExactlyElementsOf(expected);
        assertThat(paged.list(catalog, "tenant-a", Optional.empty())).containsExactlyElementsOf(expected);
        assertThat(paged.list(catalog, "tenant-a", Optional.of("db"))).isEmpty();
        assertThatThrownBy(() -> new LanceCatalogStore(fixture.authority(), 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private LancePgSdkTestInputs.Prepared prepare(String dataset, String writeId, LanceWriteOperation operation,
            long version, int... values) throws Exception {
        return LancePgSdkTestInputs.write(fixture, warehouse, warehouse.resolve(dataset + ".lance").toString(),
                writeId, operation, version, values);
    }
    private void publish(String execution, PreparedSourcePublication publication, AtomicInteger winners, AtomicInteger conflicts) {
        try {
            fixture.acceptRegistered(execution, publication);
            winners.incrementAndGet();
        } catch (IllegalStateException conflict) {
            if (!conflict.getMessage().contains("CAS conflict")) throw conflict;
            conflicts.incrementAndGet();
        }
    }
}
