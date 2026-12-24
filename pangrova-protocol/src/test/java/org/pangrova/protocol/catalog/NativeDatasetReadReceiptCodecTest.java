package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Hydrated;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ObjectRequirement;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority.SelectedMembers;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadResult;
import org.pangrova.protocol.v2.LancePartitionObjectRequirement;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.SecurityContext;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeDatasetReadReceiptCodecTest {
    @Test
    void blobFieldRequiresSingletonInventoryFromExactAcceptedVersion() {
        var intent = Sha256Digests.sha256Hex("intent");
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 2),
                "tenant", "table", 1, "s3://bucket/db/t", 3, "_pangrova/prepared/" + intent + ".manifest",
                new byte[32], new byte[32], 8, "V2", intent, 1, Sha256Digests.sha256Hex("route"));
        var inventory = org.pangrova.protocol.v2.LanceBlobStageInventory.newBuilder()
                .setPublicationIntentSha256(com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(intent)))
                .setPhysicalSchemaSha256(com.google.protobuf.ByteString.copyFrom(source.schemaSha256()))
                .addBlobFieldIds(0).setRows(3).setVersion(3);
        assertThat(LanceBlobStageEvidence.acceptedField(source, inventory.build().toByteArray()))
                .isEqualTo(new LanceBlobStageEvidence.AcceptedField(0, 3));
        for (var bad : List.of(inventory.clone().setVersion(2), inventory.clone().addBlobFieldIds(1),
                inventory.clone().clearPhysicalSchemaSha256(), inventory.clone().clearPublicationIntentSha256())) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    LanceBlobStageEvidence.acceptedField(source, bad.build().toByteArray()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                new NativeDatasetReadReceiptPort.BlobWindow("payload", 0, Long.MAX_VALUE, 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void canonicalPartitionCarriesOnlyOriginalSelectedReceiptAndSeparateCompleteSeal() throws Exception {
        String route = Sha256Digests.sha256Hex("route");
        String root = "s3://bucket/db/t";
        String intent = Sha256Digests.sha256Hex("intent");
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        byte[] manifestHash = HexFormat.of().parseHex(Sha256Digests.sha256Hex("manifest"));
        byte[] schemaHash = HexFormat.of().parseHex(Sha256Digests.sha256Hex("schema"));
        var deployment = new SourceCatalogDeployment("lake", "catalog-incarnation", 2);
        var snapshot = new AcceptedSourceSnapshot(deployment, "tenant", "table", 1, root, 3,
                manifestPath, manifestHash, schemaHash, 8, "V2", intent, 1, route);
        var publication = SourceRetentionIdentity.from(snapshot);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setConnectorProvider("lance").setCatalogIncarnationId("catalog-incarnation")
                .setCatalogRevision(2).setConfigurationFingerprint(
                        ProtocolChecksums.sha256("catalog".getBytes(StandardCharsets.UTF_8))).build();
        var reference = SourceSnapshotCodec.encode(snapshot, catalog);
        var partition = ScanPartitionDetail.newBuilder().setAcceptedSnapshot(reference)
                .setPartitionId(7).setPhysicalRows(2).setManifestSha256(reference.getManifestSha256())
                .setPhysicalSchemaSha256(reference.getPhysicalSchemaSha256()).build();
        var scope = new CatalogObjectMembership.Scope(route, root);
        var manifest = receipt(scope, manifestPath, "manifest-v1", "manifest");
        var first = receipt(scope, "data/part-a.lance", "part-v1", "part");
        var other = receipt(scope, "data/part-b.lance", "part-v2", "other");
        var complete = CatalogObjectMembership.verifyExact(scope,
                List.of(new Required(first.uri(), 4), new Required(other.uri(), 5)).iterator(),
                List.of(first, other).iterator()).digest(scope);
        var selected = CatalogObjectMembership.verifyExact(scope,
                List.of(new Required(first.uri(), 4)).iterator(), List.of(first).iterator()).digest(scope);
        var requirements = new Requirements(publication, 7, 2,
                List.of(new ObjectRequirement("data/part-a.lance", 4)));
        var closure = new AcceptedSourceClosure(publication, manifest, 2, complete);
        var hydrated = new Hydrated(snapshot, requirements, new SelectedMembers(closure, List.of(first), selected));

        var bound = NativeDatasetReadReceiptCodec.bind(partition, hydrated);
        var wire = ScanPartitionDetail.parseFrom(
                NativeDatasetReadPlanCodec.freezeProjection(bound, List.of("key")).toByteArray());
        assertThat(wire.getExactReadReceipts().getPhysicalProjectionList()).containsExactly("key");
        assertThat(wire.getAcceptedSnapshot()).isEqualTo(reference);
        assertThat(wire.getExactReadReceipts().getManifest().getRevision())
                .isEqualTo(ObjectRevisionCodec.encode(manifest.revision()));
        assertThat(wire.getExactReadReceipts().getObjectsCount()).isEqualTo(1);
        assertThat(wire.getExactReadReceipts().getObjects(0).getRevision())
                .isEqualTo(ObjectRevisionCodec.encode(first.revision()));

        var original = NativeDatasetReadReceiptCodec.decodeOriginalSelection(wire);
        assertThat(original.manifest()).isEqualTo(manifest);
        assertThat(original.objects()).containsExactly(first);
        assertThat(original.selectedMembershipSha256()).isEqualTo(selected);
        assertThat(original.completeDataObjects()).isEqualTo(2);
        assertThat(original.completeMembershipSha256()).isEqualTo(complete).isNotEqualTo(selected);

        var decoded = NativeDatasetReadReceiptCodec.decode(wire, requirements);
        assertThat(decoded.manifest()).isEqualTo(manifest);
        assertThat(decoded.objects()).containsExactly(first);
        assertThat(decoded.selectedMembershipSha256()).isEqualTo(selected);
        assertThat(decoded.completeDataObjects()).isEqualTo(2);
        assertThat(decoded.completeMembershipSha256()).isEqualTo(complete).isNotEqualTo(selected);
        assertThat(decoded).isEqualTo(original);
        // V1 wire bytes use the absent/default-zero profile. Even a complete, valid V1 subset
        // must reject unknown or P2 profiles and every extra extent field on the ordinary route.
        var legacyWire = wire.getExactReadReceipts();
        assertThat(legacyWire.getClosureProfileValue()).isZero();
        assertThat(legacyWire.toByteArray()).isEqualTo(legacyWire.toBuilder()
                .setClosureProfile(LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_LEGACY)
                .build().toByteArray());
        for (var invalid : List.of(legacyWire.toBuilder().setClosureProfileValue(1),
                legacyWire.toBuilder().setClosureProfile(
                        LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK),
                legacyWire.toBuilder().setExtentRoot(LanceBlobExtentRoot.getDefaultInstance()),
                legacyWire.toBuilder().setExtentPack(legacyWire.getManifest()),
                legacyWire.toBuilder().addMemberProofs(LanceBlobMemberProof.getDefaultInstance()))) {
            var altered = wire.toBuilder().setExactReadReceipts(invalid).build();
            assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decodeOriginalSelection(altered))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decode(altered, requirements))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        var manifestOnly = manifestPlan(snapshot, partition, closure, scope, requirements);
        NativeDatasetReadPlanCodec.requireSameCompleteSeal(manifestOnly, wire);
    }

    @Test
    void extentPackRequiresExactOriginalRouteAndNeverBecomesLegacyMembership() {
        String route = Sha256Digests.sha256Hex("route");
        String dataset = "s3://bucket/db/t";
        String intent = Sha256Digests.sha256Hex("intent");
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        var deployment = new SourceCatalogDeployment("lake", "catalog-incarnation", 2);
        var reference = new AcceptedSourceSnapshot(deployment, "tenant", "table", 1, dataset, 3, manifestPath,
                hash("manifest").toByteArray(), hash("schema").toByteArray(), 8, "V2", intent, 2, route);
        var scope = new CatalogObjectMembership.Scope(route, dataset);
        var manifest = receipt(scope, manifestPath, "manifest-v1", "manifest");
        String packSha = Sha256Digests.sha256Hex("extent pack");
        String packPath = "_pangrova/blob-extents/" + intent + "/" + packSha + ".bin";
        var pack = receipt(scope, packPath, "pack-v1", "extent pack");
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1)
                .setSourceScopeSha256(com.google.protobuf.ByteString.copyFrom(
                        LanceBlobExtentProfile.sourceScope(reference)))
                .setPublicationIntentSha256(com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(intent)))
                .setVersion(3).setRows(2).setDataObjects(1).setDataBytes(4).setBlobFieldId(0)
                .setRowRootSha256(hash("row root")).setMemberRootSha256(hash("member root"))
                .setPackIndexSha256(hash("pack index")).setPackIndexBytes(4)
                .setPackSha256(hash("extent pack")).setPackBytes(11).build();
        var original = AcceptedSourceClosure.extentPack(reference, manifest, root, pack);
        assertThat(original.profile()).isEqualTo(AcceptedSourceClosure.Profile.EXTENT_PACK);
        assertThat(original.extentPack().root()).isEqualTo(root);
        assertThat(original.extentPack().pack()).isEqualTo(pack);
        assertThat(original.publication()).isEqualTo(SourceRetentionIdentity.from(reference));
        assertThat(original).isEqualTo(AcceptedSourceClosure.extentPack(reference, manifest, root, pack));
        assertThatThrownBy(original::dataMembershipSha256).isInstanceOf(IllegalArgumentException.class);
        // An old mutation must stop immediately, without asking the catalog to enumerate this root.
        var authority = (SourceExactClosureAuthority) java.lang.reflect.Proxy.newProxyInstance(
                SourceExactClosureAuthority.class.getClassLoader(), new Class<?>[] {SourceExactClosureAuthority.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("acceptedExactClosure")) return java.util.Optional.of(original);
                    throw new AssertionError("Unexpected legacy catalog call " + method.getName());
                });
        assertThatThrownBy(() -> NativeDatasetMutationCodec.completeReceipts(reference, authority))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Legacy complete membership");

        assertThatThrownBy(() -> new SelectedMembers(original, List.of(), Sha256Digests.sha256Hex("empty")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeRetainedManifestScan.attach(
                org.pangrova.protocol.v2.DatasetScanPartitionsRequest.newBuilder(), reference, original, 1024))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Legacy complete membership");
        for (var invalid : List.of(root.toBuilder().setVersion(4), root.toBuilder().setPackBytes(12),
                root.toBuilder().setPackSha256(hash("different pack")),
                root.toBuilder().setSourceScopeSha256(hash("different source")),
                root.toBuilder().setPublicationIntentSha256(hash("different intent")))) {
            assertThatThrownBy(() -> AcceptedSourceClosure.extentPack(reference, manifest, invalid.build(), pack))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> AcceptedSourceClosure.extentPack(reference, manifest, root,
                receipt(scope, "unrelated/extent.bin", "pack-v1", "extent pack")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AcceptedSourceClosure.extentPack(reference, manifest, root, manifest))
                .isInstanceOf(IllegalArgumentException.class);
        var legacy = new AcceptedSourceClosure(SourceRetentionIdentity.from(reference), manifest, 1, packSha);
        assertThat(legacy.profile()).isEqualTo(AcceptedSourceClosure.Profile.LEGACY);
        assertThat(legacy.dataMembershipSha256()).isEqualTo(packSha);
        assertThat(legacy).isNotEqualTo(original);
        assertThatThrownBy(legacy::extentPack).isInstanceOf(IllegalArgumentException.class);
    }

    private static com.google.protobuf.ByteString hash(String text) {
        return com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(Sha256Digests.sha256Hex(text)));
    }

    @Test
    void finalReadRelRetainsPredicateColumnAndNestedRootWithPhysicalPositionInExactOrder() {
        var i64 = io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()
                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)).build();
        var string = io.substrait.proto.Type.newBuilder().setString(io.substrait.proto.Type.String.newBuilder()
                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)).build();
        var nested = io.substrait.proto.Type.newBuilder().setStruct(io.substrait.proto.Type.Struct.newBuilder()
                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED).addTypes(i64)).build();
        var schema = io.substrait.proto.NamedStruct.newBuilder()
                .addAllNames(List.of("payload", "member", "predicate", "$pangrova$row_position",
                        "$pangrova$source_id"))
                .setStruct(io.substrait.proto.Type.Struct.newBuilder()
                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(nested).addTypes(i64).addTypes(i64).addTypes(string));
        var read = io.substrait.proto.ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                        .addAllNames(List.of("lake", "data", "table")));
        // The bound read still needs all physical base fields even though
        // the final project emits only its first logical nested column.
        var projected = io.substrait.proto.ProjectRel.newBuilder()
                .setInput(io.substrait.proto.Rel.newBuilder().setRead(read))
                .setCommon(io.substrait.proto.RelCommon.newBuilder()
                        .setEmit(io.substrait.proto.RelCommon.Emit.newBuilder().addOutputMapping(0)));
        var plan = io.substrait.proto.Plan.newBuilder()
                .setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                .addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(io.substrait.proto.RelRoot.newBuilder()
                        .setInput(io.substrait.proto.Rel.newBuilder().setProject(projected))
                        .addAllNames(List.of("payload", "member")))).build();
        var split = org.pangrova.protocol.v2.DataSplit.newBuilder().setConnectorId("lance")
                .setSourceId("lake.data.table").setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake"))
                .setFileDetail(org.pangrova.protocol.v2.FileSplitDetail.newBuilder()
                        .setFileFormat(org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_LANCE)
                        .setScanPartition(ScanPartitionDetail.newBuilder().setAcceptedSnapshot(
                                AcceptedSourceSnapshotRef.newBuilder().setVersion(3)))).build();
        var physical = NativeDatasetReadPlanCodec.physicalProjection(plan);
        var compute = org.pangrova.protocol.v2.TaskRequest.newBuilder()
                .setTaskKind(org.pangrova.protocol.v2.TaskKind.TASK_KIND_SHUFFLE_WRITE)
                .setSubstraitPlan(plan.toByteString()).setDeadlineEpochMs(1000);
        compute.getAttemptBuilder().setAttemptId(0).setFencingToken(1).setControlEpoch(1)
                .getExecutionOwnerBuilder().setOwnerId("coordinator").setOwnerIncarnation("process").setFencingToken(1);
        compute.getResourceGrantBuilder().setObjectStoreReadBytes(65536).setNativeMemoryBytes(65536);
        compute.getExecutionOptionsBuilder().getShuffleBuilder().setPartitionCount(1)
                .getExecutionBindingBuilder().setExecutionOwner(compute.getAttempt().getExecutionOwner());
        assertThat(NativeDatasetReadPlanCodec.retainedExportProjection(compute.build()).requireSplit(split))
                .containsExactlyElementsOf(physical.requireSplit(split));
        compute.getAttemptBuilder().setAttemptId(-1);
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> NativeDatasetReadPlanCodec.retainedExportProjection(compute.build()))
                .isInstanceOf(IllegalArgumentException.class);
        compute.getAttemptBuilder().setAttemptId(0).clearFencingToken();
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> NativeDatasetReadPlanCodec.retainedExportProjection(compute.build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(physical.requireSplit(split)).containsExactly("payload", "predicate", "$pangrova$row_position");
        var emitted = plan.toBuilder();
        var scan = emitted.getRelationsBuilder(0).getRootBuilder().getInputBuilder()
                .getProjectBuilder().getInputBuilder().getReadBuilder();
        scan.getCommonBuilder().getEmitBuilder().addOutputMapping(1).addOutputMapping(0);
        assertThat(NativeDatasetReadPlanCodec.physicalProjection(emitted.build()).requireSplit(split))
                .containsExactly("payload", "predicate", "$pangrova$row_position");
        scan.getBaseSchemaBuilder().setNames(3, "revision").setNames(4, "origin");
        assertThat(NativeDatasetReadPlanCodec.physicalProjection(emitted.build()).requireSplit(split))
                .containsExactly("predicate", "payload");
        scan.getCommonBuilder().getEmitBuilder().setOutputMapping(0, 0);
        assertThat(NativeDatasetReadPlanCodec.physicalProjection(emitted.build()).requireSplit(split))
                .containsExactly("payload", "predicate", "revision", "origin");
        scan.getCommonBuilder().getEmitBuilder().setOutputMapping(0, 1);
        scan.getFilterBuilder().getLiteralBuilder().setBoolean(true);
        assertThat(NativeDatasetReadPlanCodec.physicalProjection(emitted.build()).requireSplit(split))
                .containsExactly("payload", "predicate", "revision", "origin");
        // A second partition reuses the same frozen stage projection.
        var second = split.toBuilder().setFileDetail(split.getFileDetail().toBuilder()
                .setScanPartition(split.getFileDetail().getScanPartition().toBuilder().setPartitionId(9))).build();
        assertThat(physical.requireSplit(second)).containsExactly("payload", "predicate", "$pangrova$row_position");
    }

    @Test
    void ordinaryExchangeConsumerUsesOnlyItsOwnNamedSourceProjection() {
        var i64 = io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()
                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)).build();
        var schema = io.substrait.proto.NamedStruct.newBuilder()
                .addAllNames(List.of("id", "payload"))
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().addTypes(i64).addTypes(i64));
        var read = io.substrait.proto.Rel.newBuilder().setRead(io.substrait.proto.ReadRel.newBuilder()
                .setBaseSchema(schema).setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                        .addAllNames(List.of("lake", "data", "table")))).build();
        var exchanged = io.substrait.proto.NamedStruct.newBuilder().addNames("upstream")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder().addTypes(i64));
        var detail = org.pangrova.protocol.v2.RelationDetailEnvelope.newBuilder().setSchemaVersion(1)
                .setExchangeInput(org.pangrova.protocol.v2.ExchangeInputDetail.newBuilder()
                        .setPlanNodeId("exchange-input").setExchangeId("stage-0").setUpstreamStageId(0)
                        .setDownstreamStageId(1).setPartitionCount(1).setOutputSchema(exchanged)).build();
        var exchange = io.substrait.proto.Rel.newBuilder().setExtensionLeaf(
                io.substrait.proto.ExtensionLeafRel.newBuilder().setDetail(com.google.protobuf.Any.pack(detail)));
        var root = io.substrait.proto.Rel.newBuilder().setCross(
                io.substrait.proto.CrossRel.newBuilder().setLeft(read).setRight(exchange));
        var plan = io.substrait.proto.Plan.newBuilder()
                .setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                .addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(io.substrait.proto.RelRoot.newBuilder()
                        .setInput(root).addAllNames(List.of("id", "payload", "upstream")))).build();
        var split = org.pangrova.protocol.v2.DataSplit.newBuilder().setConnectorId("lance")
                .setSourceId("lake.data.table").setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake"))
                .setFileDetail(org.pangrova.protocol.v2.FileSplitDetail.newBuilder()
                        .setFileFormat(org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_LANCE)
                        .setScanPartition(ScanPartitionDetail.newBuilder().setAcceptedSnapshot(
                                AcceptedSourceSnapshotRef.newBuilder().setVersion(3)))).build();
        assertThat(NativeDatasetReadPlanCodec.physicalProjection(plan).requireSplit(split))
                .containsExactly("id", "payload");
    }

    private static ScanPartitionDetail manifestPlan(AcceptedSourceSnapshot snapshot, ScanPartitionDetail partition,
            AcceptedSourceClosure closure, CatalogObjectMembership.Scope scope, Requirements requirements) throws Exception {
        var empty = new Requirements(requirements.publication(), requirements.partitionId(),
                requirements.physicalRows(), List.of());
        String emptyDigest = CatalogObjectMembership.verifyExact(scope,
                List.<Required>of().iterator(), List.<ExactReceipt>of().iterator()).digest(scope);
        var original = NativeDatasetReadReceiptCodec.bind(partition,
                new Hydrated(snapshot, empty, new SelectedMembers(closure, List.of(), emptyDigest)));
        var request = DatasetPlanPartitionReadRequest.newBuilder()
                .setCatalog(partition.getAcceptedSnapshot().getCatalog())
                .setSecurity(SecurityContext.newBuilder().setTenantId(snapshot.tenant()))
                .setManifestPartition(original).addPhysicalProjection("key")
                .setDeadlineEpochMs(1000).setMetadataBudgetBytes(64).build();
        var plan = DatasetPlanPartitionReadResult.newBuilder().setManifestPartition(original)
                .setSdkJoined(true).addPhysicalProjection("key")
                .addObjects(LancePartitionObjectRequirement.newBuilder().setRelativePath("data/part-a.lance")
                        .setExpectedSizeBytes(4)).build();
        var response = RuntimeCommandResponse.newBuilder().setSuccess(true)
                .setPayload(com.google.protobuf.Any.pack(plan)).build();
        assertThat(NativeDatasetReadReceiptCodec.decodeOriginalSelection(original).objects()).isEmpty();
        assertThat(NativeDatasetReadPlanCodec.decode(
                DatasetPlanPartitionReadRequest.parseFrom(request.toByteArray()),
                RuntimeCommandResponse.parseFrom(response.toByteArray()))).isEqualTo(requirements);
        return original;
    }

    private static ExactReceipt receipt(CatalogObjectMembership.Scope scope, String relative, String version,
            String contents) {
        var revision = new ExactObjectRevision(StorageType.S3, scope.namespaceId(), "db/t/" + relative,
                version, contents.getBytes(StandardCharsets.UTF_8).length);
        return new ExactReceipt(scope.tableRoot() + "/" + relative, revision, Sha256Digests.sha256Hex(contents));
    }
}
