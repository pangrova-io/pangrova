package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobCandidateSelection;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Wire and bounded catalog-target evidence, not official SDK execution or provider receipts. */
class LanceBlobStageEvidenceTest {
    private static final String ID = "4a".repeat(32);
    private static final String MANIFEST = "_pangrova/prepared/" + ID + ".manifest";
    private static final UUID TX = UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001");
    private static final LanceBlobStageEvidence.Expected GRANT =
            new LanceBlobStageEvidence.Expected(TX, 1234567, 65536, 65536);

    @Test
    void preservesOriginalSdkOrderPathsAndSeparatesTheTwoSchemaIdentities() {
        var evidence = verify(original());
        assertThat(evidence.inventory().getMembersList()).extracting(Member::getRelativePath)
                .containsExactly("_blobs/media", MANIFEST, "_transactions/0-" + TX + ".txn", "data/part.lance");
        assertThat(evidence.target(0).objectKey()).isEqualTo("warehouse/set/_blobs/media");
        assertThat(evidence.target(3).sizeBytes()).isEqualTo(10);
        assertThat(evidence.inventory().getPhysicalSchemaSha256())
                .isNotEqualTo(evidence.inventory().getSemanticSchemaSha256());
        assertThat(evidence.inventory().getBlobFieldIdsList()).containsExactly(0);
    }

    @Test
    void originalPublicationStillRequiresOneExplicitStableSdkField() {
        assertThat(verify(original()).inventory().getBlobFieldIdsList()).containsExactly(0);
        assertThatThrownBy(() -> verify(original().toBuilder().clearBlobFieldIds().build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> verify(original().toBuilder().addBlobFieldIds(7).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(verify(original().toBuilder().clearBlobFieldIds().addBlobFieldIds(7).build())
                .inventory().getBlobFieldIdsList()).containsExactly(7);
    }

    @Test
    void verifiesEveryOriginalMemberNotOnlyTheHeader() {
        var altered = original().toBuilder();
        altered.getMembersBuilder(3).setSha256(bytes("cc".repeat(32)));
        assertThatThrownBy(() -> verify(altered.build())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void verifiesOriginalStageAndMetadataGrantsIndependently() {
        var original = original();
        var grant = new LanceBlobStageEvidence.Expected(TX, 1234567, 20, 65536);
        assertThatThrownBy(() -> LanceBlobStageEvidence.verify(reservation(), grant, original.toByteArray()))
                .hasMessageContaining("inventory");
    }

    @Test
    void matchesTheActualOriginalTransactionAndIntentEvenForIdenticalData() {
        var other = new LanceBlobStageEvidence.Expected(UUID.randomUUID(), 1234567, 65536, 65536);
        assertThatThrownBy(() -> LanceBlobStageEvidence.verify(reservation(), other, original().toByteArray()))
                .hasMessageContaining("original CREATE");
    }

    @Test
    void joinsEveryDurableOrdinalAndSealsOnlyDataAndMedia() {
        var evidence = verify(original());
        var receipts = receipts(evidence);
        var result = evidence.verifyReceipts(receipts.iterator());
        var scope = new CatalogObjectMembership.Scope(reservation().exactRevisionScopeSha256(),
                reservation().base().datasetUri());
        assertThat(result.manifest()).isEqualTo(receipts.get(1));
        assertThat(result.transaction()).isEqualTo(receipts.get(2));
        assertThat(result.dataAndMedia()).containsExactly(receipts.get(0), receipts.get(3));
        var keys = List.of(new Required(receipts.get(0).uri(), 11), new Required(receipts.get(3).uri(), 10));
        var seal = CatalogObjectMembership.verifyExact(scope, keys.iterator(), result.dataAndMedia().iterator());
        assertThat(result.membership().digest(scope)).isEqualTo(seal.digest(scope));
        assertThat(result.membership().objectCount(scope)).isEqualTo(2);
        receipts.clear();
        assertThat(result.dataAndMedia()).hasSize(2);
    }

    @Test
    void requiresEntireOriginalInventoryIncludingTheTransactionAtItsOrdinal() {
        var evidence = verify(original());
        var receipts = receipts(evidence);
        var transaction = receipts.remove(2);
        assertThatThrownBy(() -> evidence.verifyReceipts(receipts.iterator()))
                .isInstanceOf(IllegalArgumentException.class);
        receipts.add(transaction);
        assertThatThrownBy(() -> evidence.verifyReceipts(receipts.iterator()))
                .isInstanceOf(IllegalArgumentException.class);
        Collections.swap(receipts, 2, 3);
        receipts.add(transaction);
        assertThatThrownBy(() -> evidence.verifyReceipts(receipts.iterator()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void checksContentAndExactTargetsForMetadataAndPayloadAlike() {
        var evidence = verify(original());
        for (int i = 0; i < evidence.inventory().getMembersCount(); i++) {
            var receipts = receipts(evidence);
            var expected = receipts.get(i);
            receipts.set(i, new ExactReceipt(expected.uri(), expected.revision(), ID));
            assertThatThrownBy(() -> evidence.verifyReceipts(receipts.iterator()))
                    .isInstanceOf(IllegalArgumentException.class);
            var other = receipts.get((i + 1) % receipts.size());
            receipts.set(i, new ExactReceipt(expected.uri(), other.revision(), expected.sha256()));
            assertThatThrownBy(() -> evidence.verifyReceipts(receipts.iterator()))
                    .isInstanceOf(IllegalArgumentException.class);
            receipts.set(i, new ExactReceipt(other.uri(), expected.revision(), expected.sha256()));
            assertThatThrownBy(() -> evidence.verifyReceipts(receipts.iterator()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void catalogProjectionPreservesTheOriginalMemberIdentityAndOrder() {
        var evidence = verify(original());
        var candidate = evidence.candidate(evidence.verifyReceipts(receipts(evidence).iterator()));
        assertThat(candidate.version()).isEqualTo(evidence.inventory().getVersion());
        assertThat(evidence.memberCount()).isEqualTo(evidence.inventory().getMembersCount());
        for (int i = 0; i < evidence.memberCount(); i++) {
            var original = evidence.inventory().getMembers(i);
            var member = evidence.member(i);
            assertThat(member).isEqualTo(candidate.members().get(i));
            assertThat(member.role()).isEqualTo(original.getRole().name());
            assertThat(member.relativePath()).isEqualTo(original.getRelativePath());
            assertThat(member.sizeBytes()).isEqualTo(original.getSizeBytes());
            assertThat(member.sha256()).isEqualTo(HexFormat.of().formatHex(original.getSha256().toByteArray()));
        }
    }

    @Test
    void catalogSelectionPreservesTheOriginalWireBytesAndJoinedObservation() {
        var evidence = verify(original());
        var candidate = evidence.candidate(evidence.verifyReceipts(receipts(evidence).iterator()));
        byte[] retirement = new byte[] {7, 8};
        var selection = LanceBlobCandidateCodec.selection(candidate, GRANT, retirement);
        var expectedWire = LanceBlobCandidateSelection.newBuilder().setInventory(candidate.inventory())
                .setManifest(candidate.manifest()).setTransaction(candidate.transaction())
                .addAllDataAndMedia(candidate.dataAndMedia()).setMetadataBudgetBytes(GRANT.metadataBytes())
                .setRetirementResponseSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(retirement))).build();
        assertThat(selection.wireSelection().toByteArray()).isEqualTo(expectedWire.toByteArray());
        assertThat(selection).isEqualTo(LanceBlobCandidateCodec.selection(candidate, GRANT, retirement));
        assertThat(selection).isNotEqualTo(LanceBlobCandidateCodec.selection(candidate, GRANT, new byte[] {9}));

        var original = LanceBlobCandidateObserveResult.newBuilder().setSdkJoined(true)
                .setSelectionSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(expectedWire.toByteArray())))
                .setInventorySha256(candidate.inventory().getInventorySha256())
                .setPhysicalSchemaSha256(candidate.inventory().getPhysicalSchemaSha256())
                .setSemanticSchemaSha256(candidate.inventory().getSemanticSchemaSha256())
                .setRows(candidate.inventory().getRows()).addFieldRows(LanceBlobCandidateObserveResult.FieldRows.newBuilder()
                        .setFieldId(0).setRowsSha256(bytes(ID))).build();
        var observed = LanceBlobCandidateCodec.observeOriginal(candidate, "https://worker.invalid", selection,
                original.toByteArray());
        assertThat(LanceBlobCandidateCodec.requireOriginalResult(selection, original.toByteArray())
                .getFieldRows(0).getFieldId()).isZero();
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireOriginalResult(selection,
                original.toBuilder().clearFieldRows().build().toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);
        var undeclared = original.getFieldRows(0).toBuilder().setFieldId(7);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireOriginalResult(selection,
                original.toBuilder().setFieldRows(0, undeclared).build().toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);
        var immutable = original.getFieldRows(0).toBuilder().clearFieldId();
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireOriginalResult(selection,
                original.toBuilder().setFieldRows(0, immutable).build().toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(observed.rows()).isEqualTo(original.getRows());
        assertThat(observed.selectionSha256()).isEqualTo(original.getSelectionSha256().toByteArray());
        assertThat(observed.observationSha256()).isEqualTo(Sha256Digests.sha256().digest(original.toByteArray()));
        assertThatThrownBy(() -> LanceBlobCandidateCodec.observeOriginal(candidate, "https://worker.invalid",
                LanceBlobCandidateCodec.selection(candidate, GRANT, new byte[] {9}), original.toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void appendParentReopensOriginalCompleteMediaReceiptAndStableFieldWitness() {
        var initial = reservation();
        var inventory = original();
        var evidence = verify(inventory);
        var retained = evidence.verifyReceipts(receipts(evidence).iterator());
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment("scope", "instance", 1);
        var manifest = retained.manifest();
        var accepted = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(deployment,
                initial.base().key().tenant(), initial.base().tableId(), initial.base().generation(),
                initial.base().datasetUri(), 1, MANIFEST, HexFormat.of().parseHex(manifest.sha256()),
                initial.base().schemaSha256(), manifest.revision().sizeBytes(), "V2", ID,
                deployment.revision(), initial.exactRevisionScopeSha256());
        var catalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName(deployment.catalog()).setCatalogIncarnationId(deployment.incarnation())
                .setCatalogRevision(deployment.revision()).setConnectorProvider("lance")
                .setConfigurationFingerprint(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(
                        new byte[] {1})).build();
        var snapshot = org.pangrova.protocol.source.SourceSnapshotCodec.encode(accepted, catalog);
        var binding = org.pangrova.protocol.v2.WriteOutputBinding.newBuilder()
                .setLance(org.pangrova.protocol.v2.LanceWriteBinding.newBuilder()
                        .setCatalog(catalog).setOperation(
                                org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                        .setExpectedReadVersion(1).setBaseSnapshot(snapshot))
                .build();
        var old = initial.base();
        var state = new SourceTableState(old.key(), old.tableId(), old.datasetUri(), old.generation(),
                2, 1, inventory.getRows(), old.schemaSha256(), old.payload());
        String next = "5b".repeat(32);
        var append = new SourcePublicationReservation(state, "append", next,
                "_pangrova/prepared/" + next + ".manifest", Optional.of(accepted),
                initial.exactRevisionScopeSha256());
        var scope = new CatalogObjectMembership.Scope(initial.exactRevisionScopeSha256(), old.datasetUri());
        var closure = new AcceptedSourceClosure(
                org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(accepted),
                manifest, retained.membership().objectCount(scope), retained.membership().digest(scope));
        var observation = LanceBlobCandidateObserveResult.newBuilder().setSdkJoined(true)
                .setSelectionSha256(bytes("ba".repeat(32))).setInventorySha256(inventory.getInventorySha256())
                .setPhysicalSchemaSha256(inventory.getPhysicalSchemaSha256())
                .setSemanticSchemaSha256(inventory.getSemanticSchemaSha256()).setRows(inventory.getRows())
                .addFieldRows(LanceBlobCandidateObserveResult.FieldRows.newBuilder()
                        .setFieldId(0).setRowsSha256(bytes("d1".repeat(32)))).build();
        var parent = LanceBlobAppendParent.original(append, closure, retained.dataAndMedia(),
                binding.toByteArray(), inventory.toByteArray(), observation.toByteArray());
        assertThat(parent.wire().getSnapshot()).isEqualTo(snapshot);
        assertThat(parent.wire().getFieldRowsSha256()).isEqualTo(observation.getFieldRows(0).getRowsSha256());
        assertThat(parent.wire().hasFieldSegmentSeal()).isFalse();
        var segments = org.pangrova.protocol.v2.LanceBlobRowSegmentSeal.newBuilder()
                .setFormatVersion(2).setSegmentCount(1).setRootSha256(bytes("1e".repeat(32))).build();
        var withSegments = observation.toBuilder().setFieldRows(0,
                observation.getFieldRows(0).toBuilder().setSegmentSeal(segments)).build();
        var segmented = LanceBlobAppendParent.original(append, closure, retained.dataAndMedia(),
                binding.toByteArray(), inventory.toByteArray(), withSegments.toByteArray());
        assertThat(segmented.wire().getFieldSegmentSeal()).isEqualTo(segments);
        assertThat(segmented.wire().getFieldRowsSha256()).isEqualTo(parent.wire().getFieldRowsSha256());
        var wrongExtent = withSegments.toBuilder().setFieldRows(0, withSegments.getFieldRows(0).toBuilder()
                .setSegmentSeal(segments.toBuilder().setSegmentCount(2))).build();
        assertThatThrownBy(() -> LanceBlobAppendParent.original(append, closure, retained.dataAndMedia(),
                binding.toByteArray(), inventory.toByteArray(), wrongExtent.toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);

        assertThat(parent.members()).containsExactlyElementsOf(retained.dataAndMedia());
        assertThat(parent.rows()).isEqualTo(4);
        assertThat(parent.memberBytes()).isEqualTo(21);
        var unknown = com.google.protobuf.UnknownFieldSet.newBuilder()
                .addField(100, com.google.protobuf.UnknownFieldSet.Field.newBuilder()
                        .addLengthDelimited(ByteString.copyFromUtf8("unknown field-row proof")).build()).build();
        var alteredField = observation.getFieldRows(0).toBuilder().setUnknownFields(unknown);
        var altered = observation.toBuilder().setFieldRows(0, alteredField).build();
        assertThatThrownBy(() -> LanceBlobAppendParent.original(append, closure, retained.dataAndMedia(),
                binding.toByteArray(), inventory.toByteArray(), altered.toByteArray()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void originalProducerRootMustBeReproducedByTheIndependentObservation() {
        var seal = org.pangrova.protocol.v2.LanceBlobRowSegmentSeal.newBuilder()
                .setFormatVersion(2).setSegmentCount(1).setRootSha256(bytes("ab".repeat(32))).build();
        var inventory = original().toBuilder().setProducerSegmentSeal(seal).build();
        assertThat(verify(inventory).inventory()).isEqualTo(inventory);
        var field = LanceBlobCandidateObserveResult.FieldRows.newBuilder().setFieldId(0)
                .setRowsSha256(bytes("d1".repeat(32)));
        var observation = LanceBlobCandidateObserveResult.newBuilder().setRows(inventory.getRows())
                .addFieldRows(field).build();
        LanceBlobCandidateCodec.requireOriginalFieldRows(original(), observation);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireOriginalFieldRows(inventory, observation))
                .hasMessageContaining("differs from its original producer");
        field.setSegmentSeal(seal.toBuilder().setRootSha256(bytes("ac".repeat(32))));
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireOriginalFieldRows(inventory,
                observation.toBuilder().setFieldRows(0, field).build()))
                .hasMessageContaining("differs from its original producer");
        LanceBlobCandidateCodec.requireOriginalFieldRows(inventory,
                observation.toBuilder().setFieldRows(0, field.setSegmentSeal(seal)).build());
        assertThatThrownBy(() -> verify(inventory.toBuilder()
                .setProducerSegmentSeal(seal.toBuilder().setSegmentCount(2)).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void originalSegmentSealRejectsWrongVersionExtentDigestAndUnknownFields() {
        var seal = org.pangrova.protocol.v2.LanceBlobRowSegmentSeal.newBuilder()
                .setFormatVersion(2).setSegmentCount(2).setRootSha256(bytes("ab".repeat(32))).build();
        LanceBlobCandidateCodec.requireSegmentSeal(257, seal);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireSegmentSeal(256, seal))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireSegmentSeal(257,
                seal.toBuilder().setFormatVersion(1).build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireSegmentSeal(257,
                seal.toBuilder().setRootSha256(bytes("ab".repeat(31))).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireSegmentSeal(4097, seal))
                .isInstanceOf(IllegalArgumentException.class);
        var unknown = com.google.protobuf.UnknownFieldSet.newBuilder().addField(100,
                com.google.protobuf.UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build();
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireSegmentSeal(257,
                seal.toBuilder().setUnknownFields(unknown).build())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rootOnlyTreeCorroboratesTheOriginalProducerAndRetainedField() {
        var segment = org.pangrova.protocol.v2.LanceBlobRowSegmentSeal.newBuilder()
                .setFormatVersion(2).setSegmentCount(1).setRootSha256(bytes("ab".repeat(32))).build();
        var tree = org.pangrova.protocol.v2.LanceBlobRowTreeSeal.newBuilder()
                .setFormatVersion(3).setPeakCount(1).setRootSha256(bytes("cd".repeat(32))).build();
        var inventory = original().toBuilder().setProducerSegmentSeal(segment).setProducerTreeSeal(tree).build();
        var field = LanceBlobCandidateObserveResult.FieldRows.newBuilder().setFieldId(0)
                .setRowsSha256(bytes("d1".repeat(32))).setSegmentSeal(segment).setTreeSeal(tree);
        var observed = LanceBlobCandidateObserveResult.newBuilder().setRows(inventory.getRows())
                .addFieldRows(field).build();
        LanceBlobCandidateCodec.requireOriginalFieldRows(inventory, observed);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireOriginalFieldRows(inventory,
                observed.toBuilder().setFieldRows(0, field.clone().clearTreeSeal()).build()))
                .hasMessageContaining("differs from its original producer");
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireOriginalFieldRows(inventory,
                observed.toBuilder().setFieldRows(0, field.clone().setTreeSeal(
                        tree.toBuilder().setRootSha256(bytes("ce".repeat(32))))).build()))
                .hasMessageContaining("differs from its original producer");
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireOriginalFieldRows(
                inventory.toBuilder().clearProducerTreeSeal().build(), observed))
                .hasMessageContaining("differs from its original producer");
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireProducerTree(
                inventory.toBuilder().clearProducerSegmentSeal().build()))
                .hasMessageContaining("cannot replace");
        // New tree evidence alone never qualifies the original metadata roster.
        assertThatThrownBy(() -> verify(inventory)).isInstanceOf(IllegalArgumentException.class);
        LanceBlobCandidateCodec.requireTreeSeal(257, tree.toBuilder().setPeakCount(2).build());
        LanceBlobCandidateCodec.requireTreeSeal(4095, tree.toBuilder().setPeakCount(5).build());
        LanceBlobCandidateCodec.requireTreeSeal(4096, tree);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireTreeSeal(4097, tree))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireTreeSeal(257, tree))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireTreeSeal(4,
                tree.toBuilder().setFormatVersion(2).build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireTreeSeal(4,
                tree.toBuilder().setRootSha256(bytes("ab".repeat(31))).build()))
                .isInstanceOf(IllegalArgumentException.class);
        var unknown = com.google.protobuf.UnknownFieldSet.newBuilder().addField(100,
                com.google.protobuf.UnknownFieldSet.Field.newBuilder().addVarint(1).build()).build();
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireTreeSeal(4,
                tree.toBuilder().setUnknownFields(unknown).build())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void retainsOnlyOneExactSegmentMetadataReceiptWithoutChangingDataMembership() {
        var original = original();
        String text = "fixture-only manifest";
        String sha = HexFormat.of().formatHex(Sha256Digests.sha256().digest(text.getBytes(StandardCharsets.UTF_8)));
        var role = Member.Role.SEGMENT_MANIFEST;
        var sidecar = member(role, LanceBlobStageEvidence.segmentManifestPath(ID, sha), text);
        var with = original.toBuilder().setProducerSegmentSeal(
                org.pangrova.protocol.v2.LanceBlobRowSegmentSeal.newBuilder()
                        .setFormatVersion(2).setSegmentCount(1).setRootSha256(bytes("1e".repeat(32))));
        var members = new ArrayList<>(original.getMembersList());
        members.add(sidecar);
        members.sort(java.util.Comparator.comparing(Member::getRelativePath));
        with.clearMembers().addAllMembers(members).setTotalBytes(original.getTotalBytes() + sidecar.getSizeBytes());
        var digest = Sha256Digests.sha256();
        digest.update("pangrova.lance.managed-blob.members.v1\0".getBytes(StandardCharsets.UTF_8));
        digest.update(java.nio.ByteBuffer.allocate(4).putInt(members.size()).array());
        for (var member : members) {
            var path = member.getRelativePathBytes();
            digest.update(java.nio.ByteBuffer.allocate(8).putInt(member.getRoleValue()).putInt(path.size()).array());
            digest.update(path.asReadOnlyByteBuffer());
            digest.update(java.nio.ByteBuffer.allocate(8).putLong(member.getSizeBytes()).array());
            digest.update(member.getSha256().asReadOnlyByteBuffer());
        }
        with.setInventorySha256(ByteString.copyFrom(digest.digest()));
        var evidence = verify(with.build());
        var retained = evidence.verifyReceipts(receipts(evidence).iterator());
        assertThat(retained.segmentManifest()).isPresent();
        assertThat(retained.dataAndMedia()).hasSize(2);
        var candidate = evidence.candidate(retained);
        assertThat(candidate.segmentManifest()).isPresent();
        assertThat(LanceBlobCandidateCodec.selection(candidate, GRANT, new byte[] {1})
                .wireSelection().hasSegmentManifest()).isTrue();
        assertThatThrownBy(() -> verify(with.clone().clearProducerSegmentSeal().build()))
                .isInstanceOf(IllegalArgumentException.class);
        var tree = org.pangrova.protocol.v2.LanceBlobRowTreeSeal.newBuilder()
                .setFormatVersion(3).setPeakCount(1).setRootSha256(bytes("be".repeat(32))).build();
        var corroborated = verify(with.clone().setProducerTreeSeal(tree).build());
        assertThat(corroborated.inventory().getProducerTreeSeal()).isEqualTo(tree);
        var corroboratedRetained = corroborated.verifyReceipts(receipts(corroborated).iterator());
        assertThat(corroboratedRetained.dataAndMedia()).isEqualTo(retained.dataAndMedia());
        assertThat(corroboratedRetained.segmentManifest()).isEqualTo(retained.segmentManifest());
    }

    private static List<ExactReceipt> receipts(LanceBlobStageEvidence evidence) {
        var receipts = new ArrayList<ExactReceipt>();
        for (var member : evidence.inventory().getMembersList()) {
            int ordinal = receipts.size();
            receipts.add(new ExactReceipt(reservation().base().datasetUri() + "/" + member.getRelativePath(),
                    evidence.target(ordinal).acknowledged("opaque-version-" + ordinal),
                    HexFormat.of().formatHex(member.getSha256().toByteArray())));
        }
        return receipts;
    }

    private static LanceBlobStageEvidence verify(LanceBlobStageInventory report) {
        return LanceBlobStageEvidence.verify(reservation(), GRANT, report.toByteArray());
    }

    private static SourcePublicationReservation reservation() {
        var base = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")), "id",
                "s3://bucket/warehouse/set", 1, 1, 0, 0, bytes("ab".repeat(32)).toByteArray(), new byte[]{1});
        return new SourcePublicationReservation(base, "ordinary", ID, MANIFEST, Optional.empty(), "11".repeat(32));
    }

    private static LanceBlobStageInventory original() {
        return LanceBlobStageInventory.newBuilder().setPublicationIntentSha256(bytes(ID))
                .setTransactionUuid(bytes("102030405060708090a0b0c0d0e0f001")).setTimestampNanos(1234567)
                .setVersion(1).setRows(4).addBlobFieldIds(0).setTotalBytes(40)
                .setInventorySha256(bytes("c6d3d6904d0519156ec59bba8dffb051d67bc5f9e55342cb162e479aef61242e"))
                .setPhysicalSchemaSha256(bytes("ab".repeat(32))).setSemanticSchemaSha256(bytes("ef".repeat(32)))
                .addMembers(member(Member.Role.MEDIA, "_blobs/media", "hello media"))
                .addMembers(member(Member.Role.MANIFEST, MANIFEST, "manifest"))
                .addMembers(member(Member.Role.TRANSACTION, "_transactions/0-" + TX + ".txn", "transaction"))
                .addMembers(member(Member.Role.DATA, "data/part.lance", "lance data")).build();
    }

    private static Member member(Member.Role role, String path, String data) {
        var payload = data.getBytes(StandardCharsets.UTF_8);
        return Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(payload.length)
                .setSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(payload))).build();
    }

    private static ByteString bytes(String hex) { return ByteString.copyFrom(HexFormat.of().parseHex(hex)); }
}
