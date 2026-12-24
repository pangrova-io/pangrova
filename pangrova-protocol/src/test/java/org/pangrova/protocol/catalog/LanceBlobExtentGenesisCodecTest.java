package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.OriginalBlobCreateScope;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobAppendBase;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobExtentSuccessorWitness;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;

import java.net.URI;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Canonical version-zero reservation and version-one framing; synthetic receipts, no provider or role grant. */
class LanceBlobExtentGenesisCodecTest {
    private static final String INTENT = Sha256Digests.sha256Hex("direct create");
    private static final String SCOPE = Sha256Digests.sha256Hex("provider scope");
    private static final ByteString SCHEMA = digest("schema");
    private static final UUID TX = UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001");
    private static final ByteString TX_BYTES = ByteString.fromHex("102030405060708090a0b0c0d0e0f001");
    private static final LanceBlobStageEvidence.Expected GRANT =
            new LanceBlobStageEvidence.Expected(TX, 1234567, 65536, 2 * 1024 * 1024);
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setConnectorProvider("lance").setCatalogIncarnationId("incarnation")
            .setCatalogRevision(3).setConfigurationFingerprint(checksum(digest("configuration"))).build();

    @Test
    void genuineCreateAndAcceptedVersionOneShareStableScopeAndExactTerminalReceipts() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var reservation = reservation(provider);
            var origin = LanceBlobExtentProfile.genesis(reservation, CATALOG);
            assertThat(origin.reservation().hasBaseSnapshot()).isFalse();
            assertThat(origin.version()).isZero();
            assertThat(origin.rows()).isZero();
            assertThat(origin.objects()).isZero();
            assertThat(origin.bytes()).isZero();
            assertThat(origin.packSha256()).isEmpty();
            var accepted = accepted(reservation);
            assertThat(origin.stableScope().toByteArray()).isEqualTo(LanceBlobExtentProfile.sourceScope(accepted));
            String golden = provider == StorageType.S3
                    ? "3826240f978a0b1ae0eb426101f1940c0d44c7e141a1b0629d554980eb042910"
                    : "8fa4461f92b4a904935863f28bb8a2bbf1351305f33c3a46ef15faf0a19ac701";
            assertThat(HexFormat.of().formatHex(origin.stableScope().toByteArray())).isEqualTo(golden);
            var input = input(origin);
            var stage = prepare(reservation, input);
            LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                    stage);
            assertThat(LanceBlobExtentProfile.genesis(stage)).isEqualTo(origin);
            var request = new LanceBlobStageAuthority.ExtentInput(
                    new LanceOriginalInputCohort.InputRequest(input, reservation.base().datasetUri()), origin);
            assertThat(request.origin()).isEqualTo(origin);
            var candidate = candidate(provider, reservation, origin, stage);
            LanceBlobCandidateCodec.requireRequest(candidate);
            assertThat(candidate.getSelection().hasCreateReservation()).isTrue();
            assertThat(candidate.getSelection().hasAppendBase()).isFalse();
            var root = candidate.getSelection().getInventory().getProducerExtentRoot();
            assertThat(root.getVersion()).isOne();
            assertThat(root.getParentPackSha256()).isEmpty();
            LanceBlobExtentProfile.requireRoot(root, accepted);
            for (var invalid : List.of(root.toBuilder().setRows(4097).build(),
                    root.toBuilder().setDataObjects(257).build(),
                    root.toBuilder().setDataBytes(256L * 1024 * 1024 + 1).build())) {
                assertThatThrownBy(() -> LanceBlobExtentProfile.requireRoot(invalid, accepted))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> LanceBlobExtentProfile.requireGenesisRoot(invalid, origin))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> LanceBlobExtentProfile.requireRoot(
                    root.toBuilder().setParentPackSha256(digest("fake parent")).build(), accepted))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void originalEmptyDefinitionAndDurableGenesisHaveIdenticalStableProviderScope() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var reservation = reservation(provider);
            var base = reservation.base();
            var deployment = accepted(reservation).deployment();
            var scope = new OriginalBlobCreateScope(base, deployment, reservation.exactRevisionScopeSha256());
            assertThat(LanceBlobExtentProfile.sourceScope(scope))
                    .isEqualTo(LanceBlobExtentProfile.genesis(reservation, CATALOG).stableScope().toByteArray())
                    .isEqualTo(LanceBlobExtentProfile.sourceScope(accepted(reservation)));
            for (var invalid : List.of(
                    new SourceTableState(base.key(), base.tableId(), base.datasetUri(), base.generation(),
                            base.revision(), 1, 1, base.schemaSha256(), base.payload()),
                    new SourceTableState(base.key(), base.tableId(), base.datasetUri(), base.generation(),
                            base.revision(), 0, 1, base.schemaSha256(), base.payload()),
                    new SourceTableState(base.key(), base.tableId(), "/tmp/local", base.generation(),
                            base.revision(), 0, 0, base.schemaSha256(), base.payload()))) {
                assertThatThrownBy(() -> new OriginalBlobCreateScope(invalid, deployment, SCOPE))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> new OriginalBlobCreateScope(base, deployment, ""))
                    .isInstanceOf(IllegalArgumentException.class);
            var another = new OriginalBlobCreateScope(base, deployment, Sha256Digests.sha256Hex("different route"));
            assertThat(LanceBlobExtentProfile.sourceScope(another))
                    .isNotEqualTo(LanceBlobExtentProfile.sourceScope(scope));
        }
    }

    @Test
    void rejectsMixedOriginForeignReservationAndLegacyFallthrough() {
        var reservation = reservation(StorageType.S3);
        var origin = LanceBlobExtentProfile.genesis(reservation, CATALOG);
        var input = input(origin);
        var wire = input.getCreateReservation();
        for (var changed : List.of(
                input.toBuilder().setAppendBase(LanceBlobAppendBase.getDefaultInstance()).build(),
                input.toBuilder().clearCreateReservation().build(),
                input.toBuilder().setRows(4097).build(),
                input.toBuilder().setCreateReservation(wire.toBuilder().setTenantId("foreign")).build(),
                input.toBuilder().setCreateReservation(wire.toBuilder()
                        .setExactRevisionScopeSha256(digest("foreign scope"))).build(),
                input.toBuilder().setCreateReservation(wire.toBuilder()
                        .setManifestRelativePath("_pangrova/prepared/" + "1".repeat(64) + ".manifest")).build(),
                input.toBuilder().setAllocation(input.getAllocation().toBuilder()
                        .setRetainedMedia(OriginalArrowRetainedMediaInput.getDefaultInstance())).build())) {
            assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE, prepare(reservation, changed)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var stage = prepare(reservation, input);
        assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                stage.toBuilder().setExtentSuccessorWitness(LanceBlobExtentSuccessorWitness.getDefaultInstance())
                        .build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobExtentProfile.requireLegacyStage(
                stage.toBuilder().setClosureProfileValue(0).setInput(input.toBuilder().setClosureProfileValue(0))
                        .build())).isInstanceOf(IllegalArgumentException.class);
        var candidate = candidate(StorageType.S3, reservation, origin, stage);
        var selection = candidate.getSelection();
        for (var changed : List.of(
                selection.toBuilder().clearCreateReservation().build(),
                selection.toBuilder().setAppendBase(LanceBlobAppendBase.getDefaultInstance()).build(),
                selection.toBuilder().setCreateReservation(wire.toBuilder().setTableId("other")).build(),
                selection.toBuilder().setInventory(selection.getInventory().toBuilder().setProducerExtentRoot(
                        selection.getInventory().getProducerExtentRoot().toBuilder()
                                .setParentPackSha256(digest("fake parent")))).build())) {
            assertThatThrownBy(() -> LanceBlobCandidateCodec.requireRequest(
                    candidate.toBuilder().setSelection(changed).build())).isInstanceOf(IllegalArgumentException.class);
        }
        var wrongSchema = new LanceBlobExtentStageSeal.Genesis(CATALOG, origin.reservation(),
                origin.datasetUri(), digest("other physical schema"));
        assertThatThrownBy(() -> LanceBlobExtentStageSeal.initial(reservation, GRANT, wrongSchema,
                prefix(reservation).toByteArray())).isInstanceOf(IllegalArgumentException.class);
    }

    private static LanceBlobCandidateObserveRequest candidate(StorageType provider,
            SourcePublicationReservation reservation, LanceBlobExtentStageSeal.Genesis origin,
            LanceBlobStageControlRequest stage) {
        var prefix = prefix(reservation);
        var proof = LanceBlobExtentStageSeal.initial(reservation, GRANT, origin, prefix.toByteArray());
        var receipts = new ArrayList<ExactReceipt>();
        for (int i = 0; i < prefix.getMembersCount(); i++) {
            receipts.add(exact(provider, reservation.base().datasetUri(), prefix.getMembers(i), i));
        }
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(1).setRows(2)
                .setSourceScopeSha256(origin.stableScope()).setPublicationIntentSha256(ByteString.fromHex(INTENT))
                .setBlobFieldId(0).setDataObjects(1).setDataBytes(10).setRowRootSha256(digest("new rows"))
                .setMemberRootSha256(digest("members")).setPackIndexSha256(digest("index"))
                .setPackIndexBytes(530).setPackBytes(4096).setPackSha256(digest("pack")).build();
        var pack = Member.newBuilder().setRole(Member.Role.EXTENT_PACK).setSizeBytes(root.getPackBytes())
                .setSha256(root.getPackSha256()).setRelativePath("_pangrova/blob-extents/" + INTENT + "/"
                        + Sha256Digests.sha256Hex("pack") + ".bin").build();
        var finalBuilder = prefix.toBuilder().addMembers(pack).setProducerExtentRoot(root)
                .setOriginalInitialInventorySha256(proof.rawSha256())
                .setVerifiedPrefixReceiptsSha256(LanceBlobExtentStageSeal.receiptDigest(
                        LanceBlobExtentStageSeal.request(reservation, proof, receipts)))
                .setTotalBytes(prefix.getTotalBytes() + pack.getSizeBytes());
        var terminal = finalBuilder.setInventorySha256(
                LanceBlobExtentStageSeal.memberDigest(finalBuilder.getMembersList(), true)).build();
        assertThat(LanceBlobExtentStageSeal.finalInventory(reservation, GRANT, proof, origin,
                receipts, terminal.toByteArray())).isEqualTo(terminal);
        assertThat(LanceBlobExtentStageSeal.recoverInitial(reservation, GRANT, origin, terminal.toByteArray())
                .inventory()).isEqualTo(prefix);
        receipts.add(exact(provider, reservation.base().datasetUri(), pack, 3));
        var selection = LanceBlobCandidateCodec.extentSelection(reservation.base().datasetUri(), terminal,
                origin.reservation(), GRANT.metadataBytes(), new byte[]{1}, receipts);
        return LanceBlobCandidateObserveRequest.newBuilder().setStage(stage.toBuilder().clearInput())
                .setSelection(selection.wireSelection()).build();
    }

    private static LanceBlobStageInventory prefix(SourcePublicationReservation reservation) {
        var value = LanceBlobStageInventory.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(ByteString.fromHex(INTENT)).setTransactionUuid(TX_BYTES)
                .setTimestampNanos(GRANT.timestampNanos()).setVersion(1).setRows(2).addBlobFieldIds(0)
                .setPhysicalSchemaSha256(SCHEMA).setSemanticSchemaSha256(digest("semantic"))
                .setProducerExtentRowRootSha256(digest("new rows")).setTotalBytes(20)
                .addMembers(member(Member.Role.MANIFEST, reservation.manifestRelativePath(), 4))
                .addMembers(member(Member.Role.TRANSACTION, "_transactions/0-" + TX + ".txn", 6))
                .addMembers(member(Member.Role.DATA, "data/" + INTENT + ".lance", 10));
        return value.setInventorySha256(LanceBlobExtentStageSeal.memberDigest(value.getMembersList(), false)).build();
    }

    private static LanceBlobStageInputRequest input(LanceBlobExtentStageSeal.Genesis origin) {
        return LanceBlobStageInputRequest.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(ByteString.fromHex(INTENT)).setTransactionUuid(TX_BYTES)
                .setTimestampNanos(GRANT.timestampNanos()).setStageBytes(GRANT.stageBytes())
                .setMetadataBytes(GRANT.metadataBytes()).setRows(2).setInputObjectBytes(16)
                .setCreateReservation(origin.reservation()).setAllocation(OriginalArrowInputAllocation.newBuilder()
                        .setMaximumRows(4096).setDatasetSchemaFenceSha256(checksum(SCHEMA))).build();
    }

    private static LanceBlobStageControlRequest prepare(SourcePublicationReservation reservation,
            LanceBlobStageInputRequest input) {
        return LanceBlobStageControlRequest.newBuilder().setClosureProfileValue(2).setCatalog(CATALOG)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("fixture"))
                .setExecutionId("execution").setControlEpoch(1).setDeadlineEpochMs(9999999999999L)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("incarnation").setFencingToken(1))
                .setInvocationId("b".repeat(32)).setRequestSha256(ProtocolChecksums.sha256(input.toByteArray()).getDigest())
                .setPublicationIntentSha256(ByteString.fromHex(INTENT)).setExactRevisionScopeSha256(ByteString.fromHex(SCOPE))
                .setDatasetUri(reservation.base().datasetUri()).setInput(input).build();
    }

    private static Member member(Member.Role role, String path, long bytes) {
        return Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(bytes).setSha256(digest(path)).build();
    }

    private static ExactReceipt exact(StorageType provider, String root, Member member, int version) {
        String uri = root + "/" + member.getRelativePath();
        return new ExactReceipt(uri, new ExactObjectRevision(provider, SCOPE, URI.create(uri).getRawPath().substring(1),
                "fixture-" + version, member.getSizeBytes()), HexFormat.of().formatHex(member.getSha256().toByteArray()));
    }

    private static SourcePublicationReservation reservation(StorageType provider) {
        String uri = provider.name().toLowerCase(java.util.Locale.ROOT) + "://bucket/db/t";
        var base = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")),
                "table", uri, 9, 1, 0, 0, SCHEMA.toByteArray(), new byte[]{1});
        return new SourcePublicationReservation(base, "execution", INTENT, "_pangrova/prepared/" + INTENT + ".manifest",
                Optional.empty(), SCOPE, SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    private static AcceptedSourceSnapshot accepted(SourcePublicationReservation reservation) {
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 9, reservation.base().datasetUri(), 1, reservation.manifestRelativePath(),
                digest("manifest").toByteArray(), SCHEMA.toByteArray(), 64, "V2", INTENT, 3, SCOPE);
    }

    private static ByteString digest(String value) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(value));
    }

    private static Checksum checksum(ByteString value) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(value).build();
    }
}
