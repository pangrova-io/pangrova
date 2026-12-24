package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.catalog.postgresql.enums.RetainedSourceSnapshotOperation;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL original accepted owner metadata and synthetic pack roots, not Native page reachability. */
class JdbcLanceBlobAncestorPacksIntegrationTest {
    private static final String PAGE = Sha256Digests.sha256Hex("synthetic prior page commitment");

    @Test
    void originalS3AncestorVersionLookupNeverEnumeratesHistoricalMembers() throws Exception {
        verify(MigratedPostgres.create(), false);
    }

    @Test
    void originalOssAncestorUsesSameImmutableScopeAndReceipt() throws Exception {
        verify(MigratedPostgres.create(), true);
    }

    static void verify(DataSource ds, boolean oss) throws Exception {
        String legacy = JdbcSourceJoinedPreparationIntegrationTest.createAcceptedLegacyBlobFixture(ds, oss);
        AcceptedSourceSnapshot first;
        AcceptedSourceSnapshot second;
        AcceptedSourceSnapshot latest;
        SourceTableKey key;
        try (var c = ds.getConnection()) {
            var old = JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(c, legacy);
            first = append(c, old, "a".repeat(64), "ancestor-first", true);
            second = append(c, first, "b".repeat(64), "ancestor-second", false);
            latest = append(c, second, "c".repeat(64), "ancestor-latest", false);
            key = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, latest,
                    "d".repeat(64), "ancestor-next").base().key();
        }

        String execution = "fixture-original-ancestor-read";
        var anchors = new JdbcExecutionAnchorStore(ds);
        var owner = anchors.tryAcquire(execution, "coordinator", "reader", Duration.ofMinutes(10)).orElseThrow();
        var fence = new JdbcExecutionTransactionFence();
        var authority = new JdbcManagedSourceCatalog(ds, latest.deployment(), ignored -> owner, fence,
                new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) {
                        throw new AssertionError("Ancestor pack metadata requires no model lookups");
                    }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> known) {
                        assertThat(known).isEmpty();
                    }
                }, (connection, principal, declaration) -> {
                    throw new AssertionError("Ancestor pack metadata requires no write permission");
                });
        var name = new QualifiedTableName(latest.deployment().catalog(), key.table().schema(), key.table().table());
        var scope = new OriginalInputDefinitionScope(execution, key.tenant(), name);
        var identity = SourceRetentionIdentity.from(latest);
        var catalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName(latest.deployment().catalog()).setConnectorProvider("lance")
                .setCatalogIncarnationId(latest.deployment().incarnation())
                .setCatalogRevision(latest.deployment().revision())
                .setConfigurationFingerprint(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[]{1}))
                .build();
        var validNeed = org.pangrova.protocol.v2.LanceBlobExtentPriorNeed.newBuilder().setVersion(first.version())
                .setOffset(25).setLength(20).setReceiptSha256(ByteString.copyFrom(new byte[32]))
                .setPageSha256(ByteString.fromHex(PAGE)).build();
        assertThatThrownBy(() -> authority.resolveOriginalExtentAncestor(scope, identity, ancestorRequest(catalog, validNeed)))
                .isInstanceOf(IllegalStateException.class);
        var held = authority.pinOriginalExtent(scope, identity);
        var pin = SnapshotPinOwner.forBlobRead(execution);
        org.pangrova.protocol.v2.LanceBlobExtentPriorNeed oldNeed;
        org.pangrova.protocol.v2.LanceBlobExtentPackReference expected;
        try (var c = ds.getConnection()) {
            c.setAutoCommit(false);
            fence.requireCurrent(c, owner.executionId(), owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken());
            JdbcRetainedSourceSnapshotAuthority.apply(c, held.snapshot(), pin, RetainedSourceSnapshotOperation.VALIDATE);
            var tip = JdbcLanceBlobExtentParents.accepted(c, latest);
            var oldest = JdbcLanceBlobExtentParents.accepted(c, first);
            var immediate = JdbcLanceBlobExtentParents.accepted(c, second);
            var oldReceipt = wire(first, oldest.closure().extentPack().pack());
            var immediateReceipt = wire(second, immediate.closure().extentPack().pack());
            var oldRange = requirement(first, oldReceipt, false, 25, 20);
            var immediateRange = requirement(second, immediateReceipt, true, 25, 20);
            var probe = JdbcLanceBlobExtentClosureMigrationTest.probe(c);
            var oldResult = JdbcLanceBlobAncestorPacks.resolve(probe.connection(), latest, tip, oldRange);
            assertThat(oldResult.reference().membershipId()).isEqualTo(first.membershipId());
            assertThat(wire(oldResult.reference(), oldResult.closure().extentPack().pack())).isEqualTo(oldReceipt);
            assertThat(oldResult.range()).isEqualTo(oldRange);
            oldNeed = validNeed.toBuilder().setReceiptSha256(ByteString.fromHex(oldRange.receiptSha256())).build();
            expected = org.pangrova.protocol.v2.LanceBlobExtentPackReference.newBuilder()
                    .setSnapshot(org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(first, catalog))
                    .setRoot(oldest.closure().extentPack().root()).setPack(oldReceipt).build();

            assertThat(probe.statements()).hasSize(3).noneMatch(sql -> sql.contains("closure_members"));
            var parent = JdbcLanceBlobAncestorPacks.resolve(c, latest, tip, immediateRange);
            assertThat(wire(parent.reference(), parent.closure().extentPack().pack())).isEqualTo(immediateReceipt);
            assertOrdinaryMismatches(c, latest, tip, first, oldReceipt, oldRange);
            fence.requireCurrent(c, owner.executionId(), owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken());
            c.rollback();
        }
        var request = ancestorRequest(catalog, oldNeed);
        var resolved = authority.resolveOriginalExtentAncestor(scope, identity, request);
        assertThat(org.pangrova.protocol.catalog.NativeLanceBlobCodec.extentAncestorReference(
                resolved, request)).isEqualTo(expected);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.NativeLanceBlobCodec.extentAncestorReference(
                resolved, ancestorRequest(catalog, validNeed))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> authority.resolveOriginalExtentAncestor(scope, identity, ancestorRequest(catalog,
                oldNeed.toBuilder().setVersion(latest.version()).build()))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> authority.resolveOriginalExtentAncestor(scope, identity, ancestorRequest(catalog, validNeed)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> authority.resolveOriginalExtentAncestor(scope, identity, ancestorRequest(
                catalog.toBuilder().setCatalogRevision(latest.deployment().revision() + 1).build(), oldNeed)))
                .isInstanceOf(IllegalArgumentException.class);
        authority.unpinRetainedSnapshot(key, identity, pin);
        assertThatThrownBy(() -> authority.resolveOriginalExtentAncestor(scope, identity, request))
                .isInstanceOf(IllegalStateException.class);
        assertThat(anchors.release(owner)).isTrue();
    }

    private static org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentAncestorRequest ancestorRequest(
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog,
            org.pangrova.protocol.v2.LanceBlobExtentPriorNeed need) {
        return org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentAncestorRequest.fromWire(catalog, need);
    }

    private static AcceptedSourceSnapshot append(Connection c, AcceptedSourceSnapshot base, String id, String execution,
            boolean legacy) throws SQLException {
        var candidate = JdbcLanceBlobExtentClosureMigrationTest.reserve(c, base.membershipId(), id, execution, 1);
        var reservation = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, base, id, execution);
        c.setAutoCommit(false);
        var prior = legacy ? JdbcLanceBlobExtentParents.originalLegacyOrigins(c, reservation).prior()
                : JdbcLanceBlobExtentParents.original(c, reservation).prior();
        c.commit();
        c.setAutoCommit(true);
        JdbcLanceBlobExtentClosureMigrationTest.enroll(c, candidate, 2);
        JdbcLanceBlobExtentClosureMigrationTest.prepareTyped(c, candidate, reservation, prior,
                ByteString.fromHex(Sha256Digests.sha256Hex("synthetic members " + id)),
                Sha256Digests.sha256Hex("synthetic pack " + id));
        return JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(c, id);
    }

    private static void assertOrdinaryMismatches(Connection c, AcceptedSourceSnapshot latest,
            JdbcLanceBlobExtentParents.ExtentParent tip, AcceptedSourceSnapshot first,
            LanceReadObjectReceipt oldReceipt, JdbcLanceBlobAncestorPacks.PriorPackRange oldRange) {
        for (var wrong : List.of(
                new JdbcLanceBlobAncestorPacks.PriorPackRange(first.version(), "", PAGE, 25, 20, PAGE),
                new JdbcLanceBlobAncestorPacks.PriorPackRange(first.version(), "d".repeat(64),
                        oldRange.receiptSha256(), 25, 20, PAGE),
                requirement(first, oldReceipt, false, 10, 20),
                requirement(first, oldReceipt, false, 95, 20),
                new JdbcLanceBlobAncestorPacks.PriorPackRange(latest.version(), "", oldRange.receiptSha256(),
                        25, 20, PAGE))) {
            assertThatThrownBy(() -> JdbcLanceBlobAncestorPacks.resolve(c, latest, tip, wrong))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    private static JdbcLanceBlobAncestorPacks.PriorPackRange requirement(AcceptedSourceSnapshot source,
            LanceReadObjectReceipt receipt, boolean explicitIntent, long offset, int length) {
        return new JdbcLanceBlobAncestorPacks.PriorPackRange(source.version(),
                explicitIntent ? source.membershipId() : "", Sha256Digests.sha256Hex(receipt.toByteArray()),
                offset, length, PAGE);
    }

    private static LanceReadObjectReceipt wire(AcceptedSourceSnapshot source, ExactReceipt pack) {
        return LanceReadObjectReceipt.newBuilder()
                .setRelativePath(pack.uri().substring(source.datasetUri().length() + 1))
                .setRevision(ObjectRevisionCodec.encode(pack.revision()))
                .setContentSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.fromHex(pack.sha256()))).build();
    }
}
