package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Synthetic exact receipt framing only; no provider operation is represented by this fixture. */
class LanceBlobExtentStageSealTest {
    private static final String OLD = Sha256Digests.sha256Hex("old");
    private static final String NEXT = Sha256Digests.sha256Hex("next");
    private static final String SCOPE = Sha256Digests.sha256Hex("provider scope");
    private static final UUID TX = UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001");
    private static final LanceBlobStageEvidence.Expected GRANT =
            new LanceBlobStageEvidence.Expected(TX, 1234567, 65536, 2 * 1024 * 1024);

    @Test
    void freezesActualReceiptVersionsAndOneTerminalPackWithoutReorderingTheOriginalPrefix() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var reservation = reservation(provider);
            var prefix = initial(reservation);
            var prior = prior(reservation);
            var proof = LanceBlobExtentStageSeal.initial(reservation, GRANT, prior, prefix.toByteArray());
            var receipts = receipts(reservation, prefix, provider);
            var finalValue = terminal(reservation, proof, receipts);
            assertThat(LanceBlobExtentStageSeal.finalInventory(reservation, GRANT, proof, prior,
                    receipts, finalValue.toByteArray())).isEqualTo(finalValue);
            assertThat(LanceBlobExtentStageSeal.recoverInitial(reservation, GRANT, prior, finalValue.toByteArray())
                    .inventory()).isEqualTo(prefix);
            assertThat(finalValue.getMembersList().subList(0, prefix.getMembersCount()))
                    .containsExactlyElementsOf(prefix.getMembersList());
            assertThat(finalValue.getMembers(prefix.getMembersCount()).getRole()).isEqualTo(Member.Role.EXTENT_PACK);
            var changed = new ArrayList<>(receipts);
            var original = changed.get(0);
            changed.set(0, new ExactReceipt(original.uri(), new ExactObjectRevision(provider,
                    SCOPE, original.revision().objectKey(), "different-version", original.revision().sizeBytes()),
                    original.sha256()));
            assertThatThrownBy(() -> LanceBlobExtentStageSeal.finalInventory(reservation, GRANT, proof,
                    prior, changed, finalValue.toByteArray())).isInstanceOf(IllegalArgumentException.class);
            Collections.reverse(changed);
            assertThatThrownBy(() -> LanceBlobExtentStageSeal.request(reservation, proof, changed))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> LanceBlobExtentStageSeal.request(reservation, proof, receipts.subList(0, 2)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rejectsMutatedPrefixSecondPackUnknownPhaseAndInsufficientPreputHeadroom() {
        var reservation = reservation(StorageType.S3);
        var prefix = initial(reservation);
        var prior = prior(reservation);
        var proof = LanceBlobExtentStageSeal.initial(reservation, GRANT, prior, prefix.toByteArray());
        var receipts = receipts(reservation, prefix, StorageType.S3);
        var finalValue = terminal(reservation, proof, receipts);
        for (var changed : List.of(
                finalValue.toBuilder().setMembers(0, finalValue.getMembers(0).toBuilder()
                        .setSha256(digest("changed bytes"))).build(),
                finalValue.toBuilder().addMembers(finalValue.getMembers(3)).build(),
                finalValue.toBuilder().setClosureProfileValue(99).build(),
                finalValue.toBuilder().setOriginalInitialInventorySha256(digest("wrong prefix")).build(),
                finalValue.toBuilder().setProducerExtentRoot(finalValue.getProducerExtentRoot().toBuilder()
                        .setDataObjects(14)).build(),
                finalValue.toBuilder().setProducerExtentRoot(finalValue.getProducerExtentRoot().toBuilder()
                        .setParentPackSha256(digest("other prior"))).build())) {
            assertThatThrownBy(() -> LanceBlobExtentStageSeal.finalInventory(reservation, GRANT,
                    proof, prior, receipts, changed.toByteArray())).isInstanceOf(IllegalArgumentException.class);
        }
        String different = Sha256Digests.sha256Hex("another intent");
        var other = new SourcePublicationReservation(reservation.base(), "another execution", different,
                "_pangrova/prepared/" + different + ".manifest", reservation.baseSnapshot(), SCOPE,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        assertThatThrownBy(() -> LanceBlobExtentStageSeal.request(other, proof, receipts))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobExtentStageSeal.finalInventory(other, GRANT,
                proof, prior, receipts, finalValue.toByteArray())).isInstanceOf(IllegalArgumentException.class);
        var wrongField = new LanceBlobExtentStageSeal.PriorExtent(prior.membershipId(), prior.stableScope(),
                prior.version(), prior.rows(), 1, prior.semanticSchema(), prior.objects(), prior.bytes(), prior.packSha256());
        assertThatThrownBy(() -> LanceBlobExtentStageSeal.initial(reservation, GRANT, wrongField, prefix.toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);
        var shortGrant = new LanceBlobStageEvidence.Expected(TX, GRANT.timestampNanos(),
                GRANT.stageBytes(), 65536);
        assertThatThrownBy(() -> LanceBlobExtentStageSeal.initial(reservation, shortGrant, prior, prefix.toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobExtentStageSeal.recoverInitial(reservation, GRANT, prior,
                finalValue.toBuilder().setOriginalInitialInventorySha256(digest("wrong prefix")).build().toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static LanceBlobExtentStageSeal.PriorExtent prior(SourcePublicationReservation reservation) {
        var parent = reservation.baseSnapshot().orElseThrow();
        return new LanceBlobExtentStageSeal.PriorExtent(parent.membershipId(),
                ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(parent)),
                parent.version(), reservation.base().rows(), 0, digest("semantic"), 12, 2000, ByteString.EMPTY);
    }

    private static LanceBlobStageInventory terminal(SourcePublicationReservation reservation,
            LanceBlobExtentStageSeal.Initial proof, List<ExactReceipt> verified) {
        var prior = reservation.baseSnapshot().orElseThrow();
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(2).setRows(4097)
                .setSourceScopeSha256(ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(prior)))
                .setPublicationIntentSha256(ByteString.fromHex(NEXT)).setBlobFieldId(0)
                .setDataObjects(13).setDataBytes(2010).setRowRootSha256(digest("new rows"))
                .setMemberRootSha256(digest("actual members")).setPackIndexSha256(digest("index"))
                .setPackIndexBytes(530).setPackBytes(4096).setPackSha256(digest("pack")).build();
        var value = proof.inventory().toBuilder().addMembers(Member.newBuilder().setRole(Member.Role.EXTENT_PACK)
                .setRelativePath("_pangrova/blob-extents/" + NEXT + "/" + Sha256Digests.sha256Hex("pack") + ".bin")
                .setSizeBytes(root.getPackBytes()).setSha256(root.getPackSha256()))
                .setProducerExtentRoot(root).setOriginalInitialInventorySha256(proof.rawSha256())
                .setVerifiedPrefixReceiptsSha256(LanceBlobExtentStageSeal.receiptDigest(
                        LanceBlobExtentStageSeal.request(reservation, proof, verified)))
                .setTotalBytes(proof.inventory().getTotalBytes() + root.getPackBytes());
        return value.setInventorySha256(LanceBlobExtentStageSeal.memberDigest(value.getMembersList(), true)).build();
    }

    private static LanceBlobStageInventory initial(SourcePublicationReservation reservation) {
        var value = LanceBlobStageInventory.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(ByteString.fromHex(NEXT))
                .setTransactionUuid(ByteString.fromHex("102030405060708090a0b0c0d0e0f001"))
                .setTimestampNanos(GRANT.timestampNanos()).setVersion(2).setRows(4097).addBlobFieldIds(0)
                .setPhysicalSchemaSha256(digest("schema")).setSemanticSchemaSha256(digest("semantic"))
                .setProducerExtentRowRootSha256(digest("new rows")).setTotalBytes(20)
                .addMembers(member(Member.Role.MANIFEST, reservation.manifestRelativePath(), 4))
                .addMembers(member(Member.Role.TRANSACTION, "_transactions/1-" + TX + ".txn", 6))
                .addMembers(member(Member.Role.DATA, "data/part.lance", 10));
        return value.setInventorySha256(LanceBlobExtentStageSeal.memberDigest(value.getMembersList(), false)).build();
    }

    private static List<ExactReceipt> receipts(SourcePublicationReservation reservation,
            LanceBlobStageInventory prefix, StorageType provider) {
        var result = new ArrayList<ExactReceipt>();
        for (int i = 0; i < prefix.getMembersCount(); i++) {
            var member = prefix.getMembers(i);
            String path = member.getRelativePath();
            result.add(new ExactReceipt(reservation.base().datasetUri() + "/" + path,
                    new ExactObjectRevision(provider, SCOPE, "db/t/" + path, "verified-" + i,
                            member.getSizeBytes()), Sha256Digests.sha256Hex(path)));
        }
        return result;
    }

    private static Member member(Member.Role role, String path, long size) {
        return Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(size).setSha256(digest(path)).build();
    }

    private static SourcePublicationReservation reservation(StorageType provider) {
        String uri = provider.name().toLowerCase(java.util.Locale.ROOT) + "://bucket/db/t";
        var parent = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 9, uri, 1, "_pangrova/prepared/" + OLD + ".manifest",
                digest("manifest").toByteArray(), digest("schema").toByteArray(), 64, "V2", OLD, 3, SCOPE);
        var base = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")),
                "table", uri, 9, 3, 1, 4096, digest("schema").toByteArray(), new byte[]{1});
        return new SourcePublicationReservation(base, "execution", NEXT, "_pangrova/prepared/" + NEXT + ".manifest",
                Optional.of(parent), SCOPE, SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    private static ByteString digest(String value) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(value));
    }
}
