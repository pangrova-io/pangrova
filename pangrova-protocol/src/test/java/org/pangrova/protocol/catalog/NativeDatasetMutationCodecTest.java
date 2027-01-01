package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.LanceAddNullableField;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.FieldEvidence;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.ManifestEvidence;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceObservedMutationManifest;
import org.pangrova.protocol.v2.LanceObservedMutationMember;
import org.pangrova.protocol.v2.LanceObservedSchemaField;
import org.pangrova.protocol.v2.ObserveRowDeletionRequest;
import org.pangrova.protocol.v2.ObserveRowDeletionResult;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceMutationCandidate;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.LanceMutationSource;
import org.pangrova.protocol.v2.LanceRenameField;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionResult;
import org.pangrova.protocol.v2.SchemaEvolutionOperation;
import org.pangrova.protocol.v2.SecurityContext;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

class NativeDatasetMutationCodecTest {
    private static final String ROOT = "s3://bucket/db/t";
    private static final String ROUTE = Sha256Digests.sha256Hex("route");
    private static final String MEMBERSHIP = Sha256Digests.sha256Hex("accepted source");
    private static final String CANDIDATE_INTENT = Sha256Digests.sha256Hex("new mutation");
    private static final String TRANSACTION = "8fa7bc7a-c1cf-4fd3-a480-8fadb8dbf988";
    private static final String MANIFEST_PATH = "_pangrova/prepared/" + MEMBERSHIP + ".manifest";
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setConnectorProvider("lance").setCatalogIncarnationId("incarnation")
            .setCatalogRevision(3L).setConfigurationFingerprint(ProtocolChecksums.sha256(bytes("catalog"))).build();
    private static final SecurityContext SECURITY = SecurityContext.newBuilder()
            .setTenantId("tenant").setPrincipal("user").build();
    private static final ExecutionOwnerIdentity OWNER = ExecutionOwnerIdentity.newBuilder().setOwnerId("coord")
            .setOwnerIncarnation("instance-1").setFencingToken(7).build();

    @Test
    void emptyOssDeleteStillRequiresItsExactManifestAndOneOwnedPage() {
        String root = "oss://bucket/db/t";
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 1, root, 3, MANIFEST_PATH,
                HexFormat.of().parseHex(Sha256Digests.sha256Hex("manifest")),
                HexFormat.of().parseHex(Sha256Digests.sha256Hex("schema")),
                8, "V2", MEMBERSHIP, 3, ROUTE);
        var scope = new CatalogObjectMembership.Scope(ROUTE, root);
        var manifest = new ExactReceipt(root + "/" + MANIFEST_PATH, new ExactObjectRevision(
                StorageType.OSS, ROUTE, "db/t/" + MANIFEST_PATH, "original-version", 8),
                Sha256Digests.sha256Hex("manifest"));
        var digest = CatalogObjectMembership.retained(scope, java.util.Collections.emptyIterator()).digest(scope);
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), manifest, 0, digest);
        var selected = NativeDatasetMutationCodec.bind(snapshot, CATALOG, closure, List.of(), source().getIntent());
        var identity = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                "53f99c69-0f47-442f-8054-403f5c969c38", "53622793-1ae1-4039-9c9f-f41b984fa007");
        var owner = org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner.newBuilder()
                .setExecutionId("owned-delete").setControlEpoch(1).setExecutionOwner(OWNER)
                .setWorkerId("worker").setWorker(identity.toProto());
        var selection = org.pangrova.protocol.v2.LanceDeleteSelection.newBuilder()
                .setAllVisible(true).setReceipts(selected.getExactReceipts());
        var builder = org.pangrova.protocol.v2.DatasetScanPartitionsRequest.newBuilder().setCatalog(CATALOG)
                .setSecurity(SECURITY).setDatasetUri(root).setVersion(snapshot.version()).setPageSize(1)
                .setAcceptedSnapshot(selected.getAcceptedSnapshot()).setDeadlineEpochMs(Long.MAX_VALUE)
                .setPhysicalSchemaSha256(selected.getAcceptedSnapshot().getPhysicalSchemaSha256())
                .setOriginalOssSelectedOwner(owner).setDeleteSelection(selection);
        NativeRetainedManifestScan.attachQualifiedOssSelected(builder, snapshot, closure, 4096);
        var request = builder.build();
        var reopened = NativeRetainedManifestScan.requireQualifiedOssSelectedMode(request);
        assertThat(SourceSnapshotCodec.encode(reopened, CATALOG)).isEqualTo(SourceSnapshotCodec.encode(snapshot, CATALOG));
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireMode(request, snapshot))
                .isInstanceOf(IllegalArgumentException.class);
        for (var malformed : List.of(request.toBuilder().clearOriginalOssSelectedOwner().build(),
                request.toBuilder().setHasCursor(true).build(), request.toBuilder().setPageSize(2).build(),
                request.toBuilder().setIncludeOriginalFields(true).build(),
                request.toBuilder().setSecurity(SECURITY.toBuilder().setTenantId("other")).build(),
                request.toBuilder().setDeleteSelection(selection.setReceipts(source().getExactReceipts())).build())) {
            assertThatThrownBy(() -> NativeRetainedManifestScan.requireQualifiedOssSelectedMode(malformed))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void stableSelectionBindsTheWholeSourceAndRejectsUnrequestedOrDuplicateIds() {
        var original = source();
        var accepted = original.getAcceptedSnapshot();
        var snapshot = NativeDatasetMutationCodec.requireSource(original, CATALOG);
        var selection = org.pangrova.protocol.v2.LanceDeleteSelection.newBuilder()
                .setReceipts(original.getExactReceipts()).setAllVisible(true).build();
        var request = org.pangrova.protocol.v2.DatasetScanPartitionsRequest.newBuilder()
                .setCatalog(CATALOG).setSecurity(SECURITY).setDatasetUri(ROOT).setVersion(accepted.getVersion())
                .setPhysicalSchemaSha256(accepted.getPhysicalSchemaSha256()).setAcceptedSnapshot(accepted)
                .setPageSize(1).setMetadataBudgetBytes(4096).setDeleteSelection(selection)
                .setRetainedManifest(original.getExactReceipts().getManifest()).build();
        NativeRetainedManifestScan.requireMode(request, snapshot);
        var fragments = request.toBuilder().clearDeleteSelection().setPageSize(3).build();
        NativeRetainedManifestScan.requireMode(fragments, snapshot);
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireMode(
                fragments.toBuilder().setIncludeOriginalFields(true).build(), snapshot))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireMode(request.toBuilder()
                .setDeleteSelection(selection.toBuilder().clearPredicate()).build(), snapshot))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireMode(request.toBuilder()
                .setDeleteSelection(selection.toBuilder().setReceipts(original.getExactReceipts().toBuilder()
                        .removeObjects(0))).build(), snapshot)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireMode(request.toBuilder()
                .setIncludeOriginalFields(true).build(), snapshot)).isInstanceOf(IllegalArgumentException.class);
        var result = org.pangrova.protocol.v2.DatasetScanPartitionsResult.newBuilder()
                .setVersion(accepted.getVersion()).setManifestSha256(accepted.getManifestSha256())
                .setPhysicalSchemaSha256(accepted.getPhysicalSchemaSha256()).setAcceptedSnapshot(accepted)
                .setRetainedManifest(request.getRetainedManifest()).setRetainedMetadataReadBytes(4096);
        var ids = org.pangrova.protocol.v2.LanceSelectedStableRows.newBuilder().setVisibleRows(2)
                .addStableRowIds(42).addStableRowIds(-1L);
        var response = org.pangrova.protocol.v2.RuntimeCommandResponse.newBuilder().setSuccess(true)
                .setPayload(com.google.protobuf.Any.pack(result.setSelectedRows(ids).build())).build();
        assertThat(NativeRetainedManifestScan.observation(request, response)
                .selectedRows().orElseThrow().getStableRowIdsList()).containsExactly(42L, -1L);
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireResult(
                request.toBuilder().clearDeleteSelection().build(), response))
                .isInstanceOf(IllegalArgumentException.class);
        var foreign = result.clone().addPartitions(org.pangrova.protocol.v2.ScanPartitionDetail.newBuilder()
                .setProtectedLanceSqlPin(com.google.protobuf.ByteString.copyFromUtf8("not a retained read"))).build();
        assertThatThrownBy(() -> NativeRetainedManifestScan.observation(request, response.toBuilder()
                .setPayload(com.google.protobuf.Any.pack(foreign)).build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeRetainedManifestScan.observation(request.toBuilder().setProtectedManifestInput(
                org.pangrova.protocol.v2.LanceProtectedManifestInput.getDefaultInstance()).build(), response))
                .isInstanceOf(IllegalArgumentException.class);
        var duplicate = response.toBuilder().setPayload(com.google.protobuf.Any.pack(
                result.setSelectedRows(ids.setStableRowIds(1, 42)).build())).build();
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireResult(request, duplicate))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void boundedRowMutationRetainsOriginalManifestAndSeparateCandidateIdentity() throws Exception {
        var source = source();
        var request = PrepareRowDeleteRequest.newBuilder().setCatalog(CATALOG).setSecurity(SECURITY)
                .setDatasetUri(ROOT).setVersion(3).setManifestSha256(source.getAcceptedSnapshot().getManifestSha256())
                .setExecutionId("execution").setExecutionOwner(OWNER).setControlEpoch(4)
                .setDeadlineEpochMs(2000).setSource(source).addAllStableRowIds(List.of(15L, 42L)).build();
        var reopened = PrepareRowDeleteRequest.parseFrom(request.toByteArray());
        var snapshot = NativeDatasetMutationCodec.requireRequest(reopened);
        assertThat(snapshot.manifestRelativePath()).isEqualTo(MANIFEST_PATH);
        assertThat(source.getExactReceipts().getObjectsCount()).isEqualTo(2);
        assertThat(source.getExactReceipts().getSelectedMembershipSha256())
                .isEqualTo(source.getExactReceipts().getCompleteMembershipSha256());
        var candidate = candidate(source);
        var result = PrepareRowDeleteResult.newBuilder().setTransactionBytes(ByteString.copyFromUtf8("txn"))
                .setManifestSha256(candidate.getSourceManifestSha256()).setNewVersion(4).setSdkJoined(true)
                .setCandidate(candidate).build();
        assertThat(NativeDatasetMutationCodec.requireCandidate(reopened,
                PrepareRowDeleteResult.parseFrom(result.toByteArray()))).isEqualTo(candidate);
        assertThat(candidate.getCandidateManifestSha256()).isNotEqualTo(candidate.getSourceManifestSha256());
    }

    @Test
    void fieldRenameCarriesPersistentIdentityAndSameFrozenTransactionAcrossSerialization() throws Exception {
        var source = source();
        var request = PrepareSchemaEvolutionRequest.newBuilder().setCatalog(CATALOG).setSecurity(SECURITY)
                .setDatasetUri(ROOT).setVersion(3).setManifestSha256(source.getAcceptedSnapshot().getManifestSha256())
                .setExecutionId("execution").setExecutionOwner(OWNER).setControlEpoch(4).setDeadlineEpochMs(2000)
                .setSource(source).setOperation(SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_RENAME_COLUMN)
                .addAllColumnNames(List.of("label", "category"))
                .setRenameField(LanceRenameField.newBuilder().setFieldId(7).setSourceName("label")
                        .setTargetName("category")).build();
        var reopened = PrepareSchemaEvolutionRequest.parseFrom(request.toByteArray());
        assertThat(NativeDatasetMutationCodec.requireRequest(reopened).version()).isEqualTo(3);
        assertThat(reopened.getRenameField().getFieldId()).isEqualTo(7);
        var candidate = candidate(source);
        var result = PrepareSchemaEvolutionResult.newBuilder()
                .setTransactionBytes(ByteString.copyFromUtf8("txn"))
                .setManifestSha256(candidate.getSourceManifestSha256()).setNewVersion(4).setSdkJoined(true)
                .setCandidate(candidate).build();
        assertThat(NativeDatasetMutationCodec.requireCandidate(reopened,
                PrepareSchemaEvolutionResult.parseFrom(result.toByteArray())).getIntent().getTransactionUuid())
                .isEqualTo(TRANSACTION);
    }

    @Test
    void wideningRequiresFreshIdentitySignedTargetAndExactlyOneBoundedReplacement() throws Exception {
        var source = source();
        var field = Field.nullable("quality", new ArrowType.Int(64, true));
        var wire = org.pangrova.protocol.v2.LanceChangeColumnType.newBuilder()
                .setSourceName("quality").setFieldId(1).setAllocatedFieldId(8).setFieldAllocationId(CANDIDATE_INTENT)
                .setArrowFieldSchema(ByteString.copyFrom(new Schema(List.of(field)).serializeAsMessage())).build();
        var request = PrepareSchemaEvolutionRequest.newBuilder().setCatalog(CATALOG).setSecurity(SECURITY)
                .setDatasetUri(ROOT).setVersion(3).setManifestSha256(source.getAcceptedSnapshot().getManifestSha256())
                .setSource(source).setOperation(SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_CHANGE_COLUMN_TYPE)
                .addColumnNames("quality").setChangeColumnType(wire).build();
        var reopened = PrepareSchemaEvolutionRequest.parseFrom(request.toByteArray());
        assertThat(NativeDatasetMutationCodec.requireRequest(reopened).version()).isEqualTo(3);
        for (var wrong : List.of(wire.toBuilder().setSourceName("other"), wire.toBuilder().setAllocatedFieldId(1),
                wire.toBuilder().setFieldAllocationId("invalid"), wire.toBuilder().setArrowFieldSchema(
                        ByteString.copyFrom(new Schema(List.of(Field.nullable("quality",
                                new ArrowType.Int(64, false)))).serializeAsMessage())))) {
            assertThatThrownBy(() -> NativeDatasetMutationCodec.requireRequest(
                    reopened.toBuilder().setChangeColumnType(wrong).build())).isInstanceOf(IllegalArgumentException.class);
        }
        var candidate = candidate(source);
        var result = PrepareSchemaEvolutionResult.newBuilder().setCandidate(candidate)
                .setManifestSha256(candidate.getSourceManifestSha256()).setNewVersion(4).setSdkJoined(true)
                .setTransactionBytes(ByteString.copyFromUtf8("txn")).build();
        assertThatThrownBy(() -> NativeDatasetMutationCodec.requireCandidate(request, result))
                .isInstanceOf(IllegalArgumentException.class);
        var full = result.toBuilder().setRewriteData(ByteString.copyFrom(new byte[512 * 1024])).build();
        assertThat(NativeDatasetMutationCodec.requireCandidate(request, full)).isEqualTo(candidate);
        assertThatThrownBy(() -> NativeDatasetMutationCodec.requireCandidate(request,
                full.toBuilder().setRewriteData(ByteString.copyFrom(new byte[512 * 1024 + 1])).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nullableAllocationRequiresOneBoundedArrowDeclarationWithTheOriginalNameAndOperation() {
        var source = source();
        var field = Field.nullable("quality", new ArrowType.Int(64, true));
        var wire = LanceAddNullableField.newBuilder().setAllocatedFieldId(8).setFieldAllocationId(CANDIDATE_INTENT)
                .setArrowFieldSchema(ByteString.copyFrom(new Schema(List.of(field)).serializeAsMessage())).build();
        var bound = PrepareSchemaEvolutionRequest.newBuilder().setCatalog(CATALOG).setSecurity(SECURITY)
                .setDatasetUri(ROOT).setVersion(3).setManifestSha256(source.getAcceptedSnapshot().getManifestSha256())
                .setSource(source).setOperation(SchemaEvolutionOperation.SCHEMA_EVOLUTION_OPERATION_ADD_NULL_COLUMN)
                .addColumnNames("quality").setAddNullableField(wire).build();
        assertThat(NativeDatasetMutationCodec.requireRequest(bound).version()).isEqualTo(3);
        for (var changed : List.of(bound.toBuilder().addColumnNames("other"),
                bound.toBuilder().setColumnNames(0, "other"),
                bound.toBuilder().setNewFieldSchema(ByteString.copyFromUtf8("opaque")),
                bound.toBuilder().setAddNullableField(wire.toBuilder().setFieldAllocationId("invalid")),
                bound.toBuilder().setAddNullableField(wire.toBuilder().setAllocatedFieldId(-1)),
                bound.toBuilder().setAddNullableField(wire.toBuilder().setArrowFieldSchema(
                        ByteString.copyFrom(new byte[65537]))))) {
            assertThatThrownBy(() -> NativeDatasetMutationCodec.requireRequest(changed.build()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void inlineDeletionFreezesOnlyManifestAndTransactionAndRetainsExactSurvivingCarrier() {
        var source = source();
        var request = PrepareRowDeleteRequest.newBuilder().setCatalog(CATALOG).setSecurity(SECURITY)
                .setDatasetUri(ROOT).setVersion(3).setManifestSha256(source.getAcceptedSnapshot().getManifestSha256())
                .setExecutionId("execution").setExecutionOwner(OWNER).setControlEpoch(4)
                .setDeadlineEpochMs(2000).setSource(source).addAllStableRowIds(List.of(15L, 42L)).build();
        var snapshot = NativeDatasetMutationCodec.requireRequest(request);
        var table = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "t")),
                snapshot.tableId(), ROOT, snapshot.generation(), 4, snapshot.version(), 4, snapshot.schemaSha256(),
                new byte[]{1});
        var reservation = new SourcePublicationReservation(table, "execution", CANDIDATE_INTENT,
                "_pangrova/prepared/" + CANDIDATE_INTENT + ".manifest", Optional.of(snapshot), ROUTE,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        var candidate = candidate(source);
        var result = PrepareRowDeleteResult.newBuilder().setTransactionBytes(ByteString.copyFromUtf8("txn"))
                .setManifestSha256(candidate.getSourceManifestSha256()).setNewVersion(4).setSdkJoined(true)
                .setCandidate(candidate).build();
        var frozenManifest = SourceMutationOutput.frozenRowDeletion(
                reservation, request, result, SourceMutationOutputKind.MANIFEST);
        var frozenTransaction = SourceMutationOutput.frozenRowDeletion(
                reservation, request, result, SourceMutationOutputKind.TRANSACTION);
        assertThat(frozenManifest.bytes()).isEqualTo(candidate.getCandidateManifestBytes());
        assertThat(frozenTransaction.bytes()).isEqualTo(result.getTransactionBytes());
        assertThat(frozenManifest.output().relativePath()).isEqualTo(reservation.manifestRelativePath());
        assertThat(frozenTransaction.output().relativePath()).isEqualTo("_transactions/3-" + TRANSACTION + ".txn");

        var wire = NativeDatasetReadReceiptCodec.decodeSelection(source.getExactReceipts(), snapshot, Optional.empty());
        var accepted = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), wire.manifest(),
                wire.completeDataObjects(), wire.completeMembershipSha256());
        String schema = HexFormat.of().formatHex(snapshot.schemaSha256());
        String codec = Sha256Digests.sha256Hex("field codec");
        var fields = List.of(new FieldEvidence(0, -1, "label", Sha256Digests.sha256Hex("string")));
        var base = new LanceInlineRowDeletionProof.Observation(
                new ManifestEvidence(3, 4, schema, accepted.manifest(), codec, fields),
                wire.objects().stream().map(item -> new Required(item.uri(), item.revision().sizeBytes())).toList());
        var manifest = receipt(reservation.manifestRelativePath(), "candidate-manifest", "manifest-next");
        var txn = receipt(frozenTransaction.output().relativePath(), "transaction-version", "txn");
        var kept = wire.objects().get(1);
        var changed = new LanceInlineRowDeletionProof.Observation(
                new ManifestEvidence(4, 2, schema, manifest, codec, fields),
                List.of(new Required(kept.uri(), kept.revision().sizeBytes())));
        var observed = new LanceInlineRowDeletionProof.RowDeletion(changed, txn, List.of(42L, 15L));
        var proof = LanceInlineRowDeletionProof.verify(reservation, request, result, accepted, base, observed);
        assertThat(proof.retainedMembers()).containsExactly(kept);
        var scope = new CatalogObjectMembership.Scope(ROUTE, ROOT);
        assertThat(proof.retainedMembershipSha256()).isEqualTo(CatalogObjectMembership.verifyExact(scope,
                changed.selected().iterator(), List.of(kept).iterator()).digest(scope));
        assertThat(proof.rows()).isEqualTo(2);
        assertThat(proof.acceptedBase()).isEqualTo(accepted);
        assertThat(proof.manifest()).isEqualTo(manifest);
        assertThat(proof.transaction()).isEqualTo(txn);

        var observation = NativeRowDeletionObservationCodec.bind(reservation, request, result, manifest, txn,
                OWNER, 4, 3000);
        var response = ObserveRowDeletionResult.newBuilder()
                .setJoinedResponseSha256(observation.getJoinedResponseSha256()).setBase(wireManifest(base))
                .setCandidate(wireManifest(changed)).setTransaction(observation.getCandidateTransaction())
                .addAllRemovedStableIds(List.of(15L, 42L)).setSdkJoined(true).build();
        try {
            NativeRowDeletionObservationCodec.requireResult(
                    ObserveRowDeletionRequest.parseFrom(observation.toByteArray()),
                    ObserveRowDeletionResult.parseFrom(response.toByteArray()));
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new AssertionError(failure);
        }
    }

    private static LanceObservedMutationManifest wireManifest(LanceInlineRowDeletionProof.Observation value) {
        var fact = value.manifest();
        return LanceObservedMutationManifest.newBuilder().setVersion(fact.version()).setRows(fact.rows())
                .setSchemaSha256(checksum(fact.schemaSha256())).setFieldCodecSha256(checksum(fact.fieldCodecSha256()))
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(ROOT, fact.manifest()))
                .addAllFields(fact.fields().stream().map(field -> LanceObservedSchemaField.newBuilder()
                        .setFieldId(field.id()).setParentFieldId(field.parentId()).setName(field.name())
                        .setSemanticSha256(checksum(field.semanticSha256())).build()).toList())
                .addAllMembers(value.selected().stream().map(member -> LanceObservedMutationMember.newBuilder()
                        .setRelativePath(member.uri().substring(ROOT.length() + 1)).setBytes(member.expectedBytes())
                        .build()).toList()).build();
    }

    private static Checksum checksum(String hex) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(hex))).build();
    }

    /** Ordinary wire fixture; these bytes are deliberately not represented as an SDK or storage qualification. */
    private static LanceMutationCandidate candidate(LanceMutationSource source) {
        return LanceMutationCandidate.newBuilder().setSourceManifestSha256(source.getAcceptedSnapshot()
                        .getManifestSha256()).setCandidateManifestBytes(ByteString.copyFromUtf8("manifest-next"))
                .setCandidateManifestSha256(ProtocolChecksums.sha256(bytes("manifest-next")))
                .setIntent(source.getIntent()).setTransactionSha256(ProtocolChecksums.sha256(bytes("txn")))
                .setTransactionRelativePath("_transactions/3-" + TRANSACTION + ".txn").build();
    }

    private static LanceMutationSource source() {
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 1, ROOT, 3, MANIFEST_PATH,
                HexFormat.of().parseHex(Sha256Digests.sha256Hex("manifest")),
                HexFormat.of().parseHex(Sha256Digests.sha256Hex("schema")),
                8, "V2", MEMBERSHIP, 3, ROUTE);
        var scope = new CatalogObjectMembership.Scope(ROUTE, ROOT);
        var manifest = receipt(MANIFEST_PATH, "manifest-version", "manifest");
        var objects = List.of(receipt("data/part-a.lance", "part-version-a", "a"),
                receipt("data/part-b.lance", "part-version-b", "b"));
        var membership = CatalogObjectMembership.retained(scope,
                objects.stream().map(object -> object.toMembershipReceipt(scope)).iterator()).digest(scope);
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), manifest,
                objects.size(), membership);
        var intent = LanceMutationIntent.newBuilder().setPublicationIntentId(CANDIDATE_INTENT)
                .setTransactionUuid(TRANSACTION).setTimestampEpochNanos(1_800_000_000_000_000_000L).build();
        return NativeDatasetMutationCodec.bind(snapshot, CATALOG, closure, objects, intent);
    }

    private static ExactReceipt receipt(String relative, String version, String content) {
        var revision = new ExactObjectRevision(StorageType.S3, ROUTE, "db/t/" + relative,
                version, bytes(content).length);
        return new ExactReceipt(ROOT + "/" + relative, revision, Sha256Digests.sha256Hex(content));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
