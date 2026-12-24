package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.OriginalArrowRetainedFileInput;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest;
import org.pangrova.protocol.v2.LanceBlobExtentFinalizeInput;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobExtentPackReference;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.LanceBlobExtentSuccessorWitness;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceBlobLegacyMemberOrigin;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.net.URI;
import java.time.Instant;
import java.util.Map;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real generated Java wire and exact receipt framing only; no signed release or provider access. */
class LanceBlobExtentSuccessorCodecTest {
    private static final String PREVIOUS = Sha256Digests.sha256Hex("accepted parent");
    private static final String NEXT = Sha256Digests.sha256Hex("next intent");
    private static final String SCOPE = Sha256Digests.sha256Hex("provider scope");
    private static final UUID TX = UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f003");
    private static final LanceBlobStageEvidence.Expected GRANT =
            new LanceBlobStageEvidence.Expected(TX, 1234567, 65536, 2 * 1024 * 1024);
    private static final ByteString TX_BYTES = ByteString.fromHex("102030405060708090a0b0c0d0e0f003");
    private static final ByteString SCHEMA = digest("schema");
    private static final ByteString SEMANTIC = digest("semantic");

    @Test
    void originalTypedStageAndIndependentObserverCarryExactParentAboveLegacyLimit() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var fixture = fixture(provider, 8193);
            var stage = prepare(fixture, fixture.input());
            LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                    stage);
            assertThat(stage.getInput().getAppendBase().getReceipts().getObjectsCount()).isZero();
            assertThat(stage.getInput().getAppendBase().getExtentRoot().getRows()).isEqualTo(8193);
            var request = candidate(fixture);
            var target = WorkerExecutionIdentity.newBuilder()
                    .setAdmissionDomainId("00000000-0000-0000-0000-000000000005")
                    .setIncarnationId("00000000-0000-0000-0000-000000000006").build();
            var original = LanceBlobCandidateCodec.observerCall(request, target);
            var invocation = new SourcePrepareInvocation("execution", NEXT, "a".repeat(32), 0, "",
                    "https://observer.invalid", original.sha256());
            LanceBlobCandidateCodec.requireRequest(original.issue(invocation));
            assertThat(request.getSelection().getInventory().getRows()).isEqualTo(8195);
            assertThat(request.getSelection().getInventory().getProducerExtentRoot().getParentPackSha256())
                    .isEqualTo(fixture.parent().prior().packSha256());
            assertThat(request.getSelection().getDataAndMediaCount()).isOne();
            assertThat(request.getSelection().getAppendBase().getLegacyOriginsCount()).isZero();
        }
    }

    @Test
    void rejectsMixedParentSpecialInputExcessDeltaAndExhaustedCumulativeLimit() {
        var fixture = fixture(StorageType.S3, 8193);
        var input = fixture.input();
        var parent = input.getAppendBase();
        for (var bad : List.of(
                input.toBuilder().setRows(4097).build(),
                input.toBuilder().setAppendBase(parent.toBuilder().setRows(8192)).build(),
                input.toBuilder().setAppendBase(parent.toBuilder().setClosureProfileValue(0)).build(),
                input.toBuilder().setAppendBase(parent.toBuilder().addLegacyOrigins(
                        LanceBlobLegacyMemberOrigin.getDefaultInstance())).build(),
                input.toBuilder().setAppendBase(parent.toBuilder().setReceipts(
                        parent.getReceipts().toBuilder().setClosureProfileValue(0))).build(),
                input.toBuilder().setAllocation(input.getAllocation().toBuilder()
                        .setRetainedMedia(OriginalArrowRetainedMediaInput.getDefaultInstance())).build())) {
            assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE, prepare(fixture, bad)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                prepare(fixture, input.toBuilder().setRows(4096).build()));
        var full = fixture(StorageType.OSS, 1L << 32);
        assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                prepare(full, full.input().toBuilder().setRows(1).build())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void retainedFileAppendUsesTheSameElectedInputAndIndependentCandidate() {
        var f = fixture(StorageType.S3, 8193);
        var file = retainedFile(f);
        var allocation = fileAllocation(f, file);
        var input = f.input().toBuilder().setRows(1).setAllocation(allocation)
                .addWinners(LanceOriginalArrowInputFragment.newBuilder().setRowsWritten(1)
                        .setInputBytes(f.input().getInputObjectBytes())).build();
        var stage = prepare(f, input);
        LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                stage);
        var bound = new LanceBlobStageAuthority.ExtentInput(
                new LanceOriginalInputCohort.InputRequest(input, f.reservation().base().datasetUri()),
                f.parent().prior());
        assertThat(bound.request().wireRequest().getAllocation().getRetainedFile()).isEqualTo(file);
        var request = candidate(f, 1, input, Optional.of(file));
        LanceBlobCandidateCodec.requireRequest(request);
        assertThat(request.getSelection().getRetainedFile()).isEqualTo(file);
        var legacy = input.getAppendBase().toBuilder().setClosureProfileValue(0).build();
        var conversion = input.toBuilder().setAppendBase(legacy).build();
        assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE, prepare(f, conversion)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("typed accepted APPEND parent");
        assertThatThrownBy(() -> new LanceBlobStageAuthority.ExtentInput(
                new LanceOriginalInputCohort.InputRequest(conversion, f.reservation().base().datasetUri()),
                f.parent().prior())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireRequest(request.toBuilder()
                .setSelection(request.getSelection().toBuilder().setAppendBase(legacy)).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("typed accepted APPEND parent");
        for (var bad : List.of(input.toBuilder().setRows(2).build(), input.toBuilder().clearWinners().build(),
                input.toBuilder().setStageBytes(input.getInputObjectBytes() + file.getRevision().getSizeBytes() - 1).build(),
                input.toBuilder().setWinners(0, input.getWinners(0).toBuilder().setRowsWritten(2)).build(),
                input.toBuilder().setWinners(0, input.getWinners(0).toBuilder().setInputBytes(17)).build(),
                input.toBuilder().setAllocation(allocation.toBuilder().setMaximumRows(2)).build(),
                input.toBuilder().setAllocation(allocation.toBuilder().setRetainedFile(file.toBuilder()
                        .setSourceSnapshot(file.getSourceSnapshot().toBuilder().setClosureProfileValue(2)))).build(),
                input.toBuilder().setAllocation(allocation.toBuilder().setRetainedMedia(
                        OriginalArrowRetainedMediaInput.getDefaultInstance())).build())) {
            assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE, prepare(f, bad)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var oss = fixture(StorageType.OSS, 8193);
        var ossInput = oss.input().toBuilder().setRows(1).setAllocation(fileAllocation(oss, file))
                .addWinners(input.getWinners(0)).build();
        assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE, prepare(oss, ossInput)))
                .isInstanceOf(IllegalArgumentException.class);
        var nonSingleton = candidate(f);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireRequest(nonSingleton.toBuilder()
                .setSelection(nonSingleton.getSelection().toBuilder().setRetainedFile(file)).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireRequest(request.toBuilder()
                .setSelection(request.getSelection().toBuilder().setRetainedFile(file.toBuilder()
                        .setExecutionId("different-owner"))).build())).isInstanceOf(IllegalArgumentException.class);
    }

    private static OriginalArrowRetainedFileInput retainedFile(Fixture f) {
        var source = new AcceptedSourceSnapshot(f.parent().snapshot().deployment(), "tenant", "files", 1,
                "s3://bucket/db/files", 1, "_pangrova/prepared/" + PREVIOUS + ".manifest",
                digest("file manifest").toByteArray(), SCHEMA.toByteArray(), 64, "V2", PREVIOUS, 3, SCOPE);
        var owner = new ExecutionAnchor("execution", "owner", "incarnation", 1, Instant.EPOCH,
                Instant.EPOCH.plusSeconds(5));
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "files"));
        var publication = UUID.fromString("11111111-1111-1111-1111-111111111111");
        var sha = Sha256Digests.sha256Hex("retained bytes");
        String locator = "pangrova-blob://exact/" + Sha256Digests.sha256Hex("tenant") + "/" + publication
                + "/22222222-2222-2222-2222-222222222222/" + "e".repeat(64) + "/" + sha;
        var row = new StageFileSnapshotAuthority.Selection(key, source, owner, "content", publication,
                Sha256Digests.sha256Hex(locator), sha, 24, "image/png");
        var revision = new ExactObjectRevision(StorageType.S3, SCOPE, "files/original", "immutable", row.bytes());
        return OriginalRetainedFile.freeze(row, f.catalog(), revision, locator, "payload").wire();
    }

    private static OriginalArrowInputAllocation fileAllocation(Fixture f, OriginalArrowRetainedFileInput file) {
        var owner = new NativeWriteAllocation(f.reservation().base().datasetUri(), NativeWriteOperation.APPEND, 3,
                SCHEMA.toByteArray(), "write", "_pangrova/write-staging/write", "generation", List.of("payload"));
        var schema = new Schema(List.of(new Field("payload",
                new FieldType(true, new ArrowType.Struct(), null, Map.of("ARROW:extension:name", "lance.blob.v2")),
                List.of(new Field("data", FieldType.nullable(new ArrowType.LargeBinary()), List.of()),
                        new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of())))));
        return OriginalArrowInputAllocationCodec.encode(OriginalArrowInputAllocationCodec.freeze(
                owner, schema, 1, 4096, 65536, 1)).toBuilder().setRetainedFile(file).build();
    }

    @Test
    void independentObserverRejectsWrongParentPackTotalsSchemaAndOriginalPrefix() {
        var fixture = fixture(StorageType.OSS, 8193);
        var request = candidate(fixture);
        var selection = request.getSelection();
        var inventory = selection.getInventory();
        var root = inventory.getProducerExtentRoot();
        for (var changed : List.of(
                inventory.toBuilder().setProducerExtentRoot(root.toBuilder().clearParentPackSha256()).build(),
                inventory.toBuilder().setProducerExtentRoot(root.toBuilder()
                        .setParentPackSha256(digest("wrong parent pack"))).build(),
                inventory.toBuilder().setProducerExtentRoot(root.toBuilder().setDataObjects(14)).build(),
                inventory.toBuilder().setProducerExtentRoot(root.toBuilder().setDataBytes(2011)).build(),
                inventory.toBuilder().setProducerExtentRoot(root.toBuilder().setBlobFieldId(1)).build(),
                inventory.toBuilder().setSemanticSchemaSha256(digest("wrong semantics")).build(),
                inventory.toBuilder().setPhysicalSchemaSha256(digest("wrong schema")).build(),
                inventory.toBuilder().setRows(12290).setProducerExtentRoot(root.toBuilder().setRows(12290)).build())) {
            assertThatThrownBy(() -> LanceBlobCandidateCodec.requireRequest(request.toBuilder()
                    .setSelection(selection.toBuilder().setInventory(changed)).build()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        // Even a self-consistent receipt digest cannot replace the original raw prefix hash.
        var fake = digest("invented original prefix");
        var receipts = LanceBlobExtentFinalizeInput.newBuilder().setInitialInventorySha256(fake)
                .addVerifiedPrefix(selection.getManifest()).addVerifiedPrefix(selection.getTransaction())
                .addAllVerifiedPrefix(selection.getDataAndMediaList()).build();
        var changed = inventory.toBuilder().setOriginalInitialInventorySha256(fake)
                .setVerifiedPrefixReceiptsSha256(LanceBlobExtentStageSeal.receiptDigest(receipts)).build();
        assertThatThrownBy(() -> LanceBlobCandidateCodec.requireRequest(request.toBuilder()
                .setSelection(selection.toBuilder().setInventory(changed)).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void originalSuccessorWitnessIsExactAndOnlyPreparationOrCandidateMayCarryIt() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var f = fixture(provider, 8193);
            var request = prepare(f, f.input());
            var witness = f.witness();
            LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                    request);
            assertThat(request.getRequestSha256()).isEqualTo(ProtocolChecksums.sha256(f.input().toByteArray()).getDigest());
            var ancestor = ancestor(f, "earlier pack");
            var withAncestor = request.toBuilder().setExtentSuccessorWitness(witness.toBuilder()
                    .addAncestors(ancestor)).build();
            LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                    withAncestor);
            assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                    withAncestor.toBuilder().setExtentSuccessorWitness(withAncestor.getExtentSuccessorWitness()
                            .toBuilder().addAncestors(ancestor)).build())).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                    request.toBuilder().setExtentSuccessorWitness(witness.toBuilder()
                            .addAncestors(ancestor(f, "unaccepted earlier pack"))).build()))
                    .isInstanceOf(IllegalArgumentException.class);
            for (var invalid : List.of(request.toBuilder().clearExtentSuccessorWitness().build(),
                    request.toBuilder().setExtentSuccessorWitness(witness.toBuilder().clearTailProofs()).build(),
                    request.toBuilder().setExtentSuccessorWitness(witness.toBuilder().setTailReceipts(0,
                            witness.getTailReceipts(0).toBuilder().setRevision(witness.getTailReceipts(0).getRevision()
                                    .toBuilder().setVersionId("unaccepted")))).build(),
                    request.toBuilder().setExtentSuccessorWitness(witness.toBuilder().addTailProofs(
                            witness.getTailProofs(0)).addTailReceipts(witness.getTailReceipts(0))).build())) {
                assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                        RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE, invalid))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE,
                    request.toBuilder().clearInput().build())).isInstanceOf(IllegalArgumentException.class);
            var candidate = candidate(f);
            LanceBlobCandidateCodec.requireRequest(candidate);
            assertThatThrownBy(() -> LanceBlobCandidateCodec.requireRequest(candidate.toBuilder()
                    .setStage(candidate.getStage().toBuilder().clearExtentSuccessorWitness()).build()))
                    .isInstanceOf(IllegalArgumentException.class);
            var aligned = fixture(provider, 8192);
            var alignedRequest = prepare(aligned, aligned.input());
            LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                    alignedRequest);
            assertThatThrownBy(() -> LanceBlobStageControlCodec.requireRequest(
                    RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                    alignedRequest.toBuilder().setExtentSuccessorWitness(witness).build()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static LanceBlobExtentPackReference ancestor(Fixture f, String content) {
        var current = f.parent().snapshot();
        String intent = Sha256Digests.sha256Hex("earlier intent");
        var reference = new AcceptedSourceSnapshot(current.deployment(), current.tenant(), current.tableId(),
                current.generation(), current.datasetUri(), 2, "_pangrova/prepared/" + intent + ".manifest",
                digest("earlier manifest").toByteArray(), current.schemaSha256(), 64, "V2", intent,
                current.acceptedOriginRevision(), current.exactRevisionScopeSha256());
        var root = f.parent().closure().extentPack().root().toBuilder().setVersion(2).setRows(8192)
                .setPublicationIntentSha256(ByteString.fromHex(intent)).clearParentPackSha256()
                .setPackSha256(digest(content)).build();
        var receipt = exact(f.provider(), reference.datasetUri(), "_pangrova/blob-extents/" + intent + "/"
                + Sha256Digests.sha256Hex(content) + ".bin", root.getPackBytes(), root.getPackSha256(), 4);
        return LanceBlobExtentPackReference.newBuilder().setSnapshot(SourceSnapshotCodec.encodeExtent(
                reference, f.catalog())).setRoot(root)
                .setPack(NativeDatasetReadReceiptCodec.encodeObject(reference.datasetUri(), receipt)).build();
    }

    private record Fixture(StorageType provider, CatalogExecutionBinding catalog,
            SourcePublicationReservation reservation, LanceBlobExtentSuccessorParent parent,
            LanceBlobStageInputRequest input, LanceBlobExtentSuccessorWitness witness) {}

    private static Fixture fixture(StorageType provider, long rows) {
        String uri = provider.name().toLowerCase(java.util.Locale.ROOT) + "://bucket/db/t";
        var deployment = new SourceCatalogDeployment("lake", "incarnation", 3);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider("lance").setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var source = new AcceptedSourceSnapshot(deployment, "tenant", "table", 9, uri, 3,
                "_pangrova/prepared/" + PREVIOUS + ".manifest", digest("parent manifest").toByteArray(),
                SCHEMA.toByteArray(), 64, "V2", PREVIOUS, 3, SCOPE);
        var data = exact(provider, uri, "data/old-carrier.lance", 2000, digest("old carrier"), 2);
        var dataWire = NativeDatasetReadReceiptCodec.encodeObject(uri, data);
        var memberProof = LanceBlobMemberProof.newBuilder().setRelativePath(dataWire.getRelativePath())
                .setRole(3).setCreatedVersion(3).setCreatedIntentSha256(ByteString.fromHex(PREVIOUS))
                .setSparseProof(ByteString.copyFrom(new byte[]{0, 0})).build();
        var memberRoot = LanceBlobMemberProofVerifier.commitment(LanceBlobExtentProfile.sourceScope(source), 3,
                ByteString.fromHex(PREVIOUS).toByteArray(), 1, 2000, memberProof, 2000, dataWire);
        var witness = LanceBlobExtentSuccessorWitness.newBuilder();
        if (rows % 256 != 0) witness.addTailProofs(memberProof).addTailReceipts(dataWire);
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(3).setRows(rows)
                .setSourceScopeSha256(ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(source)))
                .setPublicationIntentSha256(ByteString.fromHex(PREVIOUS)).setBlobFieldId(0)
                .setDataObjects(1).setDataBytes(2000).setRowRootSha256(digest("old rows"))
                .setMemberRootSha256(ByteString.copyFrom(memberRoot)).setPackIndexSha256(digest("old index"))
                .setPackIndexBytes(530).setPackBytes(4096).setPackSha256(digest("old pack"))
                .setParentPackSha256(digest("earlier pack")).build();
        var manifest = exact(provider, uri, source.manifestRelativePath(), 64, digest("parent manifest"), 0);
        var pack = exact(provider, uri, "_pangrova/blob-extents/" + PREVIOUS + "/"
                + Sha256Digests.sha256Hex("old pack") + ".bin", 4096, root.getPackSha256(), 1);
        var parent = LanceBlobExtentSuccessorParent.original(source,
                AcceptedSourceClosure.extentPack(source, manifest, root, pack), SEMANTIC, catalog);
        var table = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")),
                "table", uri, 9, 3, 3, rows, SCHEMA.toByteArray(), new byte[]{1});
        var reservation = new SourcePublicationReservation(table, "execution", NEXT,
                "_pangrova/prepared/" + NEXT + ".manifest", Optional.of(source), SCOPE,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        var input = LanceBlobStageInputRequest.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(ByteString.fromHex(NEXT)).setTransactionUuid(TX_BYTES)
                .setTimestampNanos(GRANT.timestampNanos()).setStageBytes(GRANT.stageBytes())
                .setMetadataBytes(GRANT.metadataBytes()).setRows(2).setInputObjectBytes(16)
                .setAppendBase(parent.wire()).setAllocation(OriginalArrowInputAllocation.newBuilder()
                        .setMaximumRows(4096)).build();
        return new Fixture(provider, catalog, reservation, parent, input, witness.build());
    }

    private static LanceBlobStageControlRequest prepare(Fixture f, LanceBlobStageInputRequest input) {
        return LanceBlobStageControlRequest.newBuilder().setClosureProfileValue(2).setCatalog(f.catalog())
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("fixture"))
                .setExecutionId("execution").setControlEpoch(1).setDeadlineEpochMs(9999999999999L)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("incarnation").setFencingToken(1))
                .setInvocationId("b".repeat(32)).setRequestSha256(ProtocolChecksums.sha256(input.toByteArray()).getDigest())
                .setPublicationIntentSha256(ByteString.fromHex(NEXT)).setExactRevisionScopeSha256(ByteString.fromHex(SCOPE))
                .setDatasetUri(f.reservation().base().datasetUri()).setInput(input)
                .setExtentSuccessorWitness(f.witness()).build();
    }

    private static LanceBlobCandidateObserveRequest candidate(Fixture f) {
        return candidate(f, 2, f.input(), Optional.empty());
    }

    private static LanceBlobCandidateObserveRequest candidate(Fixture f, long delta,
            LanceBlobStageInputRequest input, Optional<OriginalArrowRetainedFileInput> file) {
        var reservation = f.reservation();
        var prior = f.parent().prior();
        var prefix = LanceBlobStageInventory.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(ByteString.fromHex(NEXT)).setTransactionUuid(TX_BYTES)
                .setTimestampNanos(GRANT.timestampNanos()).setVersion(4).setRows(prior.rows() + delta).addBlobFieldIds(0)
                .setPhysicalSchemaSha256(SCHEMA).setSemanticSchemaSha256(SEMANTIC)
                .setProducerExtentRowRootSha256(digest("new rows")).setTotalBytes(20)
                .addMembers(member(Member.Role.MANIFEST, reservation.manifestRelativePath(), 4))
                .addMembers(member(Member.Role.TRANSACTION, "_transactions/3-" + TX + ".txn", 6))
                .addMembers(member(Member.Role.DATA, "data/" + NEXT + ".lance", 10));
        var initial = prefix.setInventorySha256(LanceBlobExtentStageSeal.memberDigest(prefix.getMembersList(), false)).build();
        var proof = LanceBlobExtentStageSeal.initial(reservation, GRANT, prior, initial.toByteArray());
        var receipts = new ArrayList<ExactReceipt>();
        for (int i = 0; i < initial.getMembersCount(); i++) {
            var member = initial.getMembers(i);
            receipts.add(exact(f.provider(), reservation.base().datasetUri(), member.getRelativePath(),
                    member.getSizeBytes(), member.getSha256(), i));
        }
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(4).setRows(prior.rows() + delta)
                .setSourceScopeSha256(prior.stableScope()).setPublicationIntentSha256(ByteString.fromHex(NEXT))
                .setBlobFieldId(0).setDataObjects(prior.objects() + 1).setDataBytes(2010)
                .setRowRootSha256(digest("new rows"))
                .setMemberRootSha256(digest("new members")).setPackIndexSha256(digest("new index"))
                .setPackIndexBytes(530).setPackBytes(4096).setPackSha256(digest("new pack"))
                .setParentPackSha256(prior.packSha256());
        var pack = Member.newBuilder().setRole(Member.Role.EXTENT_PACK).setSizeBytes(root.getPackBytes())
                .setSha256(root.getPackSha256()).setRelativePath("_pangrova/blob-extents/" + NEXT + "/"
                        + Sha256Digests.sha256Hex("new pack") + ".bin").build();
        var finalBuilder = initial.toBuilder().addMembers(pack).setProducerExtentRoot(root)
                .setOriginalInitialInventorySha256(proof.rawSha256())
                .setVerifiedPrefixReceiptsSha256(LanceBlobExtentStageSeal.receiptDigest(
                        LanceBlobExtentStageSeal.request(reservation, proof, receipts)))
                .setTotalBytes(initial.getTotalBytes() + pack.getSizeBytes());
        var terminal = finalBuilder.setInventorySha256(
                LanceBlobExtentStageSeal.memberDigest(finalBuilder.getMembersList(), true)).build();
        assertThat(LanceBlobExtentStageSeal.finalInventory(reservation, GRANT, proof, prior,
                receipts, terminal.toByteArray())).isEqualTo(terminal);
        receipts.add(exact(f.provider(), reservation.base().datasetUri(), pack.getRelativePath(),
                pack.getSizeBytes(), pack.getSha256(), 3));
        var selection = LanceBlobCandidateCodec.extentSelection(reservation.base().datasetUri(), terminal,
                f.parent().wire(), GRANT.metadataBytes(), new byte[]{1}, receipts, file);
        return LanceBlobCandidateObserveRequest.newBuilder().setStage(prepare(f, input).toBuilder().clearInput())
                .setSelection(selection.wireSelection()).build();
    }

    private static Member member(Member.Role role, String path, long size) {
        return Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(size).setSha256(digest(path)).build();
    }

    private static ExactReceipt exact(StorageType provider, String root, String path, long size, ByteString sha, int version) {
        String uri = root + "/" + path;
        return new ExactReceipt(uri, new ExactObjectRevision(provider, SCOPE,
                URI.create(uri).getRawPath().substring(1), "fixture-version-" + version, size),
                java.util.HexFormat.of().formatHex(sha.toByteArray()));
    }

    private static ByteString digest(String value) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(value));
    }
}
