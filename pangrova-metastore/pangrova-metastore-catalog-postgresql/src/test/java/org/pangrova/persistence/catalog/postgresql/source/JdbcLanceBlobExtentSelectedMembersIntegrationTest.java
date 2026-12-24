package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.catalog.LanceBlobMemberProofVerifier.MemberProof;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Synthetic original accepted typed root and actual durable creator receipts, no provider IO. */
class JdbcLanceBlobExtentSelectedMembersIntegrationTest {
    private static final int DEPTH = 256;
    private static final long DELTA_BYTES = 123;
    private static final HexFormat HEX = HexFormat.of();

    @Test
    void loadsOnlyOriginalCreatingReceiptsFromAcceptedSparseRoot() throws Exception {
        verify(MigratedPostgres.create());
    }

    @Test
    void originalOssExtentOwnerUsesTheSameRetainedQueryPin() throws Exception {
        verify(MigratedPostgres.create(), true);
    }

    static void verify(DataSource ds) throws Exception {
        verify(ds, false);
    }

    static void verify(DataSource ds, boolean oss) throws Exception {
        String legacy = JdbcSourceJoinedPreparationIntegrationTest.createAcceptedLegacyBlobFixture(ds, oss);
        try (var c = ds.getConnection()) {
            var ref = JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(c, legacy);
            var candidate = JdbcLanceBlobExtentClosureMigrationTest.reserve(c, legacy, "f".repeat(64),
                    "typed-extent-select", 4096);
            var reservation = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, ref,
                    candidate.id(), candidate.execution());
            c.setAutoCommit(false);
            var original = JdbcLanceBlobExtentParents.originalLegacyOrigins(c, reservation);
            c.commit();
            c.setAutoCommit(true);
            var prior = original.prior();
            var facts = new ArrayList<Fact>();
            original.members().forEach(origin -> facts.add(new Fact(
                    wire(ref.datasetUri(), origin.receipt()), origin.role().getNumber(),
                    origin.version(), HEX.parseHex(origin.membershipId()))));
            String path = "data/" + candidate.id() + ".lance";
            String uri = ref.datasetUri();
            String objectKey = uri.substring(uri.indexOf('/', uri.indexOf("://") + 3) + 1) + "/" + path;
            var deltaReceipt = new ExactReceipt(uri + "/" + path, new ExactObjectRevision(
                    oss ? StorageType.OSS : StorageType.S3,
                    ref.exactRevisionScopeSha256(), objectKey, candidate.execution() + "-version-2", DELTA_BYTES),
                    Sha256Digests.sha256Hex(new byte[]{3}));
            byte[] intent = HEX.parseHex(candidate.id());
            facts.add(new Fact(wire(uri, deltaReceipt), 3, prior.version() + 1, intent));
            facts.sort(Comparator.comparing(f -> f.wire().getRelativePath()));
            var oracle = new SparseOracle(prior.stableScope().toByteArray(), facts);
            byte[] memberRoot = hash(domain("member-root"), prior.stableScope().toByteArray(),
                    number(prior.version() + 1), intent, number(facts.size()), number(prior.bytes() + DELTA_BYTES),
                    oracle.subtree(oracle.entries(), 0));
            JdbcLanceBlobExtentClosureMigrationTest.enroll(c, candidate, 2);
            JdbcLanceBlobExtentClosureMigrationTest.prepareTyped(c, candidate, reservation, prior,
                    ByteString.copyFrom(memberRoot));
            var accepted = JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(c, candidate.id());
            var proofs = facts.stream().map(oracle::proof).toList();
            c.setAutoCommit(false);
            var observed = JdbcLanceBlobExtentClosureMigrationTest.probe(c);
            var selected = selectedWire(observed.connection(), accepted, proofs);
            assertThat(selected).containsExactlyElementsOf(facts.stream().map(Fact::wire).toList());
            assertThat(observed.statements()).hasSize(3).noneMatch(sql -> sql.contains("closure_members"));
            assertThat(proofs).allMatch(proof -> proof.getSparseProof().size() > 2);
            assertThat(selectedWire(c, accepted, List.of())).isEmpty();
            assertThat(selectedWire(c, accepted, List.of(proofs.get(0))))
                    .containsExactly(facts.get(0).wire());
            assertThatThrownBy(() -> selectedWire(c, accepted,
                    List.of(proofs.get(0), proofs.get(0)))).isInstanceOf(IllegalStateException.class);
            assertOrdinaryMismatches(c, accepted, proofs, prior.version(), legacy);
            var extra = proofs.get(proofs.size() - 1).toBuilder().setRelativePath("data/zz-extra.lance").build();
            var excessive = new ArrayList<>(proofs);
            excessive.add(extra);
            var tooMany = JdbcLanceBlobExtentClosureMigrationTest.probe(c);
            assertThatThrownBy(() -> selectedWire(
                    tooMany.connection(), accepted, excessive))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(tooMany.statements()).hasSize(2);
            c.rollback();
            c.setAutoCommit(true);
            verifyOriginalOwner(ds, reservation, accepted, proofs, selected, prior.semanticSchema());
        }
    }

    private static void verifyOriginalOwner(DataSource ds,
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted,
            List<LanceBlobMemberProof> proofs, List<LanceReadObjectReceipt> expected, ByteString originalSemantic) {
        String read = "fixture-extent-original-read";
        String other = "fixture-extent-independent-read";
        var anchors = new JdbcExecutionAnchorStore(ds);
        var owner = anchors.tryAcquire(read, "coordinator", "reader", Duration.ofMinutes(10)).orElseThrow();
        var otherOwner = anchors.tryAcquire(other, "coordinator", "reader", Duration.ofMinutes(10)).orElseThrow();
        var owners = Map.of(read, owner, other, otherOwner);
        var authority = new JdbcManagedSourceCatalog(ds, accepted.deployment(), owners::get,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) {
                        throw new AssertionError("Extent read must not request model authority");
                    }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> known) {
                        assertThat(known).isEmpty();
                    }
                }, (connection, principal, declaration) -> {
                    throw new AssertionError("Extent read must not request write permission");
                });
        var key = reservation.base().key();
        var name = new QualifiedTableName(accepted.deployment().catalog(), key.table().schema(), key.table().table());
        var scope = new OriginalInputDefinitionScope(read, key.tenant(), name);
        var another = new OriginalInputDefinitionScope(other, key.tenant(), name);
        var identity = SourceRetentionIdentity.from(accepted);
        verifyTrainingOwnerProfile(authority, scope, key, reservation.baseSnapshot().orElseThrow(), accepted,
                originalSemantic);
        assertThatThrownBy(() -> authority.selectOriginalExtent(scope, identity, MemberProof.fromWireList(proofs)))
                .isInstanceOf(IllegalStateException.class);
        var held = authority.pinOriginalExtent(scope, identity);
        assertThat(held.snapshot().reference().membershipId()).isEqualTo(accepted.membershipId());
        assertThat(held.semanticSchemaSha256()).isEqualTo(originalSemantic);
        var selected = authority.selectOriginalExtent(scope, identity, MemberProof.fromWireList(proofs));
        assertThat(selected.receipts()).containsExactlyElementsOf(expected);
        assertThat(Sha256Digests.isSha256Hex(selected.selectedMembershipSha256())).isTrue();
        var actual = new ArrayList<ExactReceipt>();
        for (var receipt : selected.receipts()) {
            actual.add(new ExactReceipt(accepted.datasetUri() + "/" + receipt.getRelativePath(),
                    ObjectRevisionCodec.decode(receipt.getRevision()), HEX.formatHex(receipt.getContentSha256()
                            .getDigest().toByteArray())));
        }
        var first = actual.get(0);
        actual.set(0, new ExactReceipt(first.uri(), new ExactObjectRevision(first.revision().provider(),
                first.revision().scopeSha256(), first.revision().objectKey(), "another-original-version",
                first.revision().sizeBytes()), first.sha256()));
        assertThatThrownBy(() -> new org.pangrova.protocol.catalog.SourceExactClosureAuthority.ExtentSelectedMembers(
                held, MemberProof.fromWireList(proofs), actual)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> authority.selectOriginalExtent(another, identity, MemberProof.fromWireList(proofs)))
                .isInstanceOf(IllegalStateException.class);
        verifyOriginalMediaOwner(authority, scope, another, key, identity,
                SourceRetentionIdentity.from(reservation.baseSnapshot().orElseThrow()), proofs, expected);
        // The legacy reader never inherits the typed route or its pin.
        assertThatThrownBy(() -> authority.acceptedExactClosure(accepted)).isInstanceOf(IllegalStateException.class);
        authority.unpinRetainedSnapshot(key, identity, SnapshotPinOwner.forBlobRead(read));
        assertThatThrownBy(() -> authority.selectOriginalExtent(scope, identity, MemberProof.fromWireList(proofs)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> authority.pinOriginalExtent(scope, identity))
                .isInstanceOf(IllegalStateException.class);
        assertThat(anchors.release(owner)).isTrue();
        assertThatThrownBy(() -> authority.selectOriginalExtent(scope, identity, MemberProof.fromWireList(proofs)))
                .isInstanceOf(ExecutionOwnerLostException.class);
    }

    private static void verifyOriginalMediaOwner(JdbcManagedSourceCatalog authority,
            OriginalInputDefinitionScope scope, OriginalInputDefinitionScope another,
            org.pangrova.connector.api.metadata.SourceTableKey key, SourceRetentionIdentity identity,
            SourceRetentionIdentity historical, List<LanceBlobMemberProof> proofs,
            List<LanceReadObjectReceipt> expected) {
        // An existing ordinary BlobRead pin is not the original retained-media APPEND owner.
        assertThatThrownBy(() -> authority.selectOriginalExtentMedia(scope, identity, MemberProof.fromWireList(proofs)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> authority.pinOriginalExtentMedia(scope, historical))
                .isInstanceOf(RuntimeException.class);
        var held = authority.pinOriginalExtentMedia(scope, identity);
        assertThat(held.snapshot().reference().membershipId()).isEqualTo(identity.membershipId());
        var selected = authority.selectOriginalExtentMedia(scope, identity, MemberProof.fromWireList(proofs));
        assertThat(selected.receipts()).containsExactlyElementsOf(expected);
        assertThatThrownBy(() -> authority.selectOriginalExtentMedia(another, identity, MemberProof.fromWireList(proofs)))
                .isInstanceOf(IllegalStateException.class);
        var altered = proofs.get(0).toBuilder().setCreatedIntentSha256(ByteString.fromHex("0".repeat(64))).build();
        assertThatThrownBy(() -> authority.selectOriginalExtentMedia(scope, identity, MemberProof.fromWireList(List.of(altered))))
                .isInstanceOf(RuntimeException.class);
        authority.unpinRetainedSnapshot(key, identity, SnapshotPinOwner.forOriginalRetainedMedia(scope.executionId()));
        assertThatThrownBy(() -> authority.selectOriginalExtentMedia(scope, identity, MemberProof.fromWireList(proofs)))
                .isInstanceOf(IllegalStateException.class);
        // Releasing media ownership leaves the ordinary query hold intact.
        assertThat(authority.selectOriginalExtent(scope, identity, MemberProof.fromWireList(proofs)).receipts())
                .containsExactlyElementsOf(expected);
    }

    /** Actual catalog owner contracts on synthetic accepted metadata; no signed provider operation is implied. */
    private static void verifyTrainingOwnerProfile(JdbcManagedSourceCatalog authority,
            OriginalInputDefinitionScope scope, org.pangrova.connector.api.metadata.SourceTableKey key,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot legacy,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot typed, ByteString originalSemantic) {
        var identity = SourceRetentionIdentity.from(typed);
        var prior = SourceRetentionIdentity.from(legacy);
        var table = new org.pangrova.connector.api.metadata.table.TableIdentity("LANCE", typed.tableId(),
                typed.datasetUri(), HEX.formatHex(typed.schemaSha256()));
        var owner = SnapshotPinOwner.forTrainingDataset("f".repeat(64));
        assertThat(authority.retainedExtentTrainingDeclaration(scope, legacy.version(), table)).isEmpty();
        var declared = authority.retainedExtentTrainingDeclaration(scope, typed.version(), table).orElseThrow();
        assertThat(declared.snapshot().reference().membershipId()).isEqualTo(typed.membershipId());
        assertThat(declared.semanticSchemaSha256()).isEqualTo(originalSemantic);
        var wrongTable = new org.pangrova.connector.api.metadata.table.TableIdentity("LANCE", "wrong-table",
                typed.datasetUri(), HEX.formatHex(typed.schemaSha256()));
        assertThatThrownBy(() -> authority.retainedExtentTrainingDeclaration(scope, typed.version(), wrongTable))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> authority.retainedBlobProfile(scope, identity, owner))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> authority.pinRetainedSnapshot(key, identity, owner))
                .hasMessageContaining("independently qualified owner");
        assertThatThrownBy(() -> authority.retainedExtentTrainingValidation(key, identity, owner))
                .isInstanceOf(IllegalStateException.class);
        var pinned = authority.pinOriginalExtentTraining(scope, identity, owner);
        assertThat(pinned.snapshot().reference().membershipId()).isEqualTo(typed.membershipId());
        assertThat(pinned.semanticSchemaSha256()).isEqualTo(originalSemantic);
        var validated = authority.retainedExtentTrainingValidation(key, identity, owner).orElseThrow();
        assertThat(validated.snapshot().reference().membershipId())
                .isEqualTo(pinned.snapshot().reference().membershipId());
        assertThat(validated.closure().extentPack().root()).isEqualTo(pinned.closure().extentPack().root());
        assertThat(validated.semanticSchemaSha256()).isEqualTo(originalSemantic);
        assertThat(authority.retainedBlobProfile(scope, identity, owner))
                .isEqualTo(org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.EXTENT_PACK);
        assertThatThrownBy(() -> authority.retainedBlobProfile(scope, prior, owner))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> authority.retainedBlobProfile(scope, identity,
                SnapshotPinOwner.forTrainingDataset("d".repeat(64))))
                .isInstanceOf(IllegalStateException.class);
        if (typed.datasetUri().startsWith("s3://")) {
            // The actual old held historical source is independently classified as legacy, even
            // though the current visible table head is a newer typed extent.
            var legacyOwner = SnapshotPinOwner.forTrainingDataset("b".repeat(64));
            authority.pinRetainedSnapshot(key, prior, legacyOwner);
            assertThat(authority.retainedBlobProfile(scope, prior, legacyOwner))
                    .isEqualTo(org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.LEGACY);
            authority.unpinRetainedSnapshot(key, prior, legacyOwner);
        }
        authority.unpinRetainedSnapshot(key, identity, owner);
        assertThatThrownBy(() -> authority.retainedExtentTrainingValidation(key, identity, owner))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> authority.retainedBlobProfile(scope, identity, owner))
                .isInstanceOf(IllegalStateException.class);
    }

    private static void assertOrdinaryMismatches(Connection c,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted,
            List<LanceBlobMemberProof> proofs, long formerVersion, String formerIntent) {
        var current = proofs.stream().filter(proof -> proof.getCreatedVersion() > formerVersion)
                .findFirst().orElseThrow();
        var outdated = current.toBuilder().setCreatedVersion(formerVersion)
                .setCreatedIntentSha256(ByteString.fromHex(formerIntent)).build();
        assertThatThrownBy(() -> selectedWire(c, accepted, List.of(outdated)))
                .isInstanceOf(IllegalStateException.class);
        var incompatible = current.toBuilder().setSparseProof(ByteString.copyFrom(new byte[]{0, 0})).build();
        assertThatThrownBy(() -> selectedWire(c, accepted, List.of(incompatible)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static List<LanceReadObjectReceipt> selectedWire(Connection c,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted, List<LanceBlobMemberProof> proofs)
            throws Exception {
        return JdbcLanceBlobExtentSelectedMembers.selected(c, accepted, MemberProof.fromWireList(proofs)).stream()
                .map(receipt -> wire(accepted.datasetUri(), receipt)).toList();
    }

    record Fact(LanceReadObjectReceipt wire, int role, long version, byte[] creator) {}

    private record Entry(byte[] key, byte[] leaf) {}

    /** Independent recursive trie oracle, unlike the production verifier's compressed bottom-up reconstruction. */
    static final class SparseOracle {
        private final byte[] scope;
        private final List<Entry> entries;
        private final byte[][] empty = new byte[DEPTH + 1][];

        SparseOracle(byte[] scope, List<Fact> facts) {
            this.scope = scope.clone();
            empty[DEPTH] = hash(domain("member-empty"));
            for (int depth = DEPTH - 1; depth >= 0; depth--) {
                empty[depth] = branch(depth, empty[depth + 1], empty[depth + 1]);
            }
            entries = facts.stream().map(this::entry).toList();
        }

        List<Entry> entries() { return entries; }

        ByteString commitment(long version, byte[] intent, long totalBytes) {
            return ByteString.copyFrom(hash(domain("member-root"), scope, number(version), intent,
                    number(entries.size()), number(totalBytes), subtree(entries, 0)));
        }

        Entry entry(Fact fact) {
            byte[] path = fact.wire().getRelativePath().getBytes(StandardCharsets.UTF_8);
            byte[] key = hash(domain("member-key"), scope, ByteBuffer.allocate(4).putInt(path.length).array(), path);
            byte[] leaf = hash(domain("member-leaf"), key, new byte[]{(byte) fact.role()}, number(fact.version()),
                    fact.creator(), number(fact.wire().getRevision().getSizeBytes()), hash(fact.wire().toByteArray()));
            return new Entry(key, leaf);
        }

        byte[] subtree(List<Entry> selected, int depth) {
            if (selected.isEmpty()) return empty[depth];
            if (depth == DEPTH) {
                assertThat(selected).hasSize(1);
                return selected.get(0).leaf();
            }
            return branch(depth, subtree(side(selected, depth, false), depth + 1),
                    subtree(side(selected, depth, true), depth + 1));
        }

        LanceBlobMemberProof proof(Fact fact) {
            byte[] key = entry(fact).key();
            var current = entries;
            var siblings = new ArrayList<byte[]>();
            for (int depth = 0; depth < DEPTH; depth++) {
                boolean right = bit(key, depth);
                byte[] other = subtree(side(current, depth, !right), depth + 1);
                if (!Arrays.equals(other, empty[depth + 1])) {
                    siblings.add(ByteBuffer.allocate(34).putShort((short) depth).put(other).array());
                }
                current = side(current, depth, right);
            }
            var sparse = ByteBuffer.allocate(2 + siblings.size() * 34).putShort((short) siblings.size());
            siblings.forEach(sparse::put);
            return LanceBlobMemberProof.newBuilder().setRelativePath(fact.wire().getRelativePath()).setRole(fact.role())
                    .setCreatedVersion(fact.version()).setCreatedIntentSha256(ByteString.copyFrom(fact.creator()))
                    .setSparseProof(ByteString.copyFrom(sparse.array())).build();
        }

        private static List<Entry> side(List<Entry> selected, int depth, boolean right) {
            return selected.stream().filter(entry -> bit(entry.key(), depth) == right).toList();
        }

        private static boolean bit(byte[] key, int depth) {
            return ((key[depth >> 3] >>> (7 - (depth & 7))) & 1) == 1;
        }

        private static byte[] branch(int depth, byte[] left, byte[] right) {
            return hash(domain("member-node"), ByteBuffer.allocate(2).putShort((short) depth).array(), left, right);
        }
    }

    static LanceReadObjectReceipt wire(String uri, ExactReceipt receipt) {
        return LanceReadObjectReceipt.newBuilder().setRelativePath(receipt.uri().substring(uri.length() + 1))
                .setRevision(ObjectRevisionCodec.encode(receipt.revision()))
                .setContentSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.fromHex(receipt.sha256()))).build();
    }

    private static byte[] domain(String type) {
        return ("pangrova.lance.managed-blob." + type + ".candidate.v1\0").getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] hash(byte[]... values) {
        var digest = Sha256Digests.sha256();
        for (byte[] value : values) digest.update(value);
        return digest.digest();
    }

    private static byte[] number(long value) {
        return ByteBuffer.allocate(8).putLong(value).array();
    }
}
