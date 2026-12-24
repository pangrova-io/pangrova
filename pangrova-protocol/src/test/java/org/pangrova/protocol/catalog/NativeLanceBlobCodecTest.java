package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.BlobFieldReadRequirements;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadResult;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.LancePartitionObjectRequirement;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.LanceBlobDescriptor;
import org.pangrova.protocol.v2.LanceBlobPlacement;
import org.pangrova.protocol.v2.LanceBlobPlanRequest;
import org.pangrova.protocol.v2.LanceBlobPlanResult;
import org.pangrova.protocol.v2.LanceBlobReadRequest;
import org.pangrova.protocol.v2.LanceBlobReadResult;
import org.pangrova.protocol.v2.SecurityContext;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeLanceBlobCodecTest {
    /** Ordinary small media-cell fixture; actual SDK observations are separately tested in Native. */
    @Test
    void exactMediaPagesKeepOriginalSealAndDistinguishNullEmptyAndEof() throws Exception {
        String route = Sha256Digests.sha256Hex("route");
        String root = "s3://bucket/db/table";
        String intent = Sha256Digests.sha256Hex("intent");
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        var scope = new CatalogObjectMembership.Scope(route, root);
        var manifest = receipt(scope, manifestPath, "manifest-v1", "manifest");
        var carrier = receipt(scope, "data/descriptor.lance", "carrier-v1", "header");
        var payload = receipt(scope, "data/media.blob", "payload-v1", "xxpictureyy");
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 2),
                "tenant", "table", 1, root, 3, manifestPath, HexFormat.of().parseHex(manifest.sha256()),
                sha("physical").getDigest().toByteArray(), manifest.revision().sizeBytes(), "V2", intent, 1, route);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(2).setConfigurationFingerprint(sha("catalog"))
                .build();
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), manifest, 2,
                CatalogObjectMembership.verifyExact(scope,
                        List.of(new CatalogObjectMembership.Required(carrier.uri(), 6),
                                new CatalogObjectMembership.Required(payload.uri(), 11)).iterator(),
                        List.of(carrier, payload).iterator()).digest(scope));
        var exact = authority(scope, closure, Map.of(carrier.uri(), carrier, payload.uri(), payload));
        // The caller gives only the historical partition and field. Observed V3 and descriptor
        // carriers come back from the joined manifest planner, never from a supplied schema checksum.
        var snapshotRef = SourceSnapshotCodec.encode(snapshot, catalog);
        // The first page can be opened without already knowing a partition id, and without listing objects.
        var discover = DatasetScanPartitionsRequest.newBuilder().setCatalog(catalog).setAcceptedSnapshot(snapshotRef)
                .setDatasetUri(root).setVersion(snapshot.version()).setPhysicalSchemaSha256(snapshotRef.getPhysicalSchemaSha256())
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader"))
                .setPageSize(1).setDeadlineEpochMs(1000);
        NativeRetainedManifestScan.attach(discover, snapshot, closure, 4096);
        var discovery = DatasetScanPartitionsRequest.parseFrom(discover.build().toByteArray());
        assertThat(discovery.getRetainedManifest().getRevision().getVersionId()).isEqualTo("manifest-v1");
        var bare = ScanPartitionDetail.newBuilder().setAcceptedSnapshot(snapshotRef)
                .setPartitionId(4).setPhysicalRows(3).setPhysicalSchemaSha256(snapshotRef.getPhysicalSchemaSha256())
                .setManifestSha256(snapshotRef.getManifestSha256()).build();
        var discovered = DatasetScanPartitionsResult.newBuilder().setVersion(snapshot.version())
                .setAcceptedSnapshot(snapshotRef).setRetainedManifest(discovery.getRetainedManifest())
                .setPhysicalSchemaSha256(snapshotRef.getPhysicalSchemaSha256()).setManifestSha256(snapshotRef.getManifestSha256())
                .setTotalPartitions(1).addPartitions(bare)
                .setRetainedMetadataReadBytes(2 * snapshot.manifestSize()).build();
        assertThat(discovery.getMetadataBudgetBytes()).isEqualTo(4096);
        assertThat(NativeRetainedManifestScan.requireResult(discovery,
                RuntimeCommandResponse.newBuilder().setSuccess(true)
                        .setPayload(com.google.protobuf.Any.pack(discovered)).build()))
                .isEqualTo(2 * snapshot.manifestSize());
        var originalFields = discovery.toBuilder().setIncludeOriginalFields(true).build();
        NativeRetainedManifestScan.requireMode(originalFields, snapshot);
        var fieldResponse = discovered.toBuilder()
                .addOriginalFields(org.pangrova.protocol.v2.LanceOriginalSourceField.newBuilder()
                        .setFieldId(0).setName("id"))
                .addOriginalFields(org.pangrova.protocol.v2.LanceOriginalSourceField.newBuilder()
                        .setFieldId(42).setName("payload")).setNextFieldId(57).build();
        var roster = NativeRetainedManifestScan.observation(originalFields,
                RuntimeCommandResponse.newBuilder().setSuccess(true)
                        .setPayload(com.google.protobuf.Any.pack(fieldResponse)).build()).schema().orElseThrow();
        assertThat(roster.nextFieldId()).hasValue(57);
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireResult(originalFields,
                RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(com.google.protobuf.Any.pack(
                        fieldResponse.toBuilder().setNextFieldId(42).build())).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireResult(discovery,
                RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(com.google.protobuf.Any.pack(
                        discovered.toBuilder().setNextFieldId(57).build())).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(roster.fields()).containsExactly(new org.pangrova.connector.api.metadata.NativeDatasetOriginalField(0, "id"),
                        new org.pangrova.connector.api.metadata.NativeDatasetOriginalField(42, "payload"));
        var noObjects = new NativeDatasetReadReceiptPort.Requirements(SourceRetentionIdentity.from(snapshot),
                4, 3, List.of());
        var historical = NativeDatasetReadReceiptCodec.bind(bare, new NativeDatasetReadReceiptPort.Hydrated(
                snapshot, noObjects, exact.selectAcceptedExactMembers(snapshot, List.of())));
        var selectField = DatasetPlanPartitionReadRequest.newBuilder().setManifestPartition(historical)
                .setCatalog(catalog).setBlobFieldId(0).setDeadlineEpochMs(1000)
                .setMetadataBudgetBytes(NativeLanceBlobCodec.MAX_METADATA_BYTES)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader")).build();
        var observations = DatasetPlanPartitionReadResult.newBuilder().setSdkJoined(true)
                .setManifestPartition(historical)
                .setBlobField(BlobFieldReadRequirements.newBuilder().setFieldId(0)
                        .setSemanticSchemaV3Sha256(sha("semantic")))
                .addObjects(LancePartitionObjectRequirement.newBuilder().setRelativePath("data/descriptor.lance")
                        .setExpectedSizeBytes(6)).build();
        var reply = RuntimeCommandResponse.newBuilder().setSuccess(true)
                .setPayload(com.google.protobuf.Any.pack(observations)).build();
        var admission = NativeDatasetReadPlanCodec.decodeBlobField(
                DatasetPlanPartitionReadRequest.parseFrom(selectField.toByteArray()),
                RuntimeCommandResponse.parseFrom(reply.toByteArray()));
        var selection = NativeLanceBlobCodec.bind(snapshot, catalog, admission, 2, 55, exact);
        assertThat(selection.getFieldId()).isZero();
        assertThat(selection.getSemanticSchemaSha256()).isEqualTo(sha("semantic"));
        assertThat(selection.getManifest()).isEqualTo(historical.getExactReadReceipts().getManifest());
        assertThat(selection.getDescriptorObjects(0).getRelativePath()).isEqualTo("data/descriptor.lance");
        assertThat(selection.getDescriptorObjectsCount()).isEqualTo(1);
        assertThat(selection.getCompleteDataObjects()).isEqualTo(2);
        assertThat(selection.getSelectedMembershipSha256()).isNotEqualTo(selection.getCompleteMembershipSha256());
        assertThat(selection.getSemanticSchemaSha256()).isNotEqualTo(
                selection.getAcceptedSnapshot().getPhysicalSchemaSha256());
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId("owner").setOwnerIncarnation("process")
                .setFencingToken(1).build();
        var security = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader").build();
        var planRequest = LanceBlobPlanRequest.newBuilder().setSelection(selection).setCatalog(catalog)
                .setSecurity(security).setExecutionId("query").setExecutionOwner(owner)
                .setControlEpoch(1).setDeadlineEpochMs(1000).build();
        assertThat(NativeLanceBlobCodec.requireRequest(planRequest).membershipId()).isEqualTo(intent);
        var plan = LanceBlobPlanResult.newBuilder().setSdkJoined(true)
                .setSelectionSha256(ProtocolChecksums.sha256(selection.toByteArray()))
                .setBlobDescriptor(LanceBlobDescriptor.newBuilder()
                        .setPlacement(LanceBlobPlacement.LANCE_BLOB_PLACEMENT_PACKED)
                        .setRelativePath("data/media.blob").setObjectOffset(2).setLength(7)).build();
        var originalPayload = NativeLanceBlobCodec.hydratePayload(snapshot, selection, plan, exact);
        assertThat(originalPayload.getRevision()).isEqualTo(
                org.pangrova.protocol.storage.ObjectRevisionCodec.encode(payload.revision()));
        var read = LanceBlobReadRequest.newBuilder().setSelection(selection).setCatalog(catalog)
                .setSecurity(security).setExecutionId("query").setExecutionOwner(owner)
                .setControlEpoch(1).setDeadlineEpochMs(1000).setOriginalPlan(plan).setPayload(originalPayload)
                .setRangeOffset(0).setRangeLength(3).build();
        var page = LanceBlobReadResult.newBuilder().setSdkJoined(true).setSelectionSha256(plan.getSelectionSha256())
                .setPlanSha256(ProtocolChecksums.sha256(plan.toByteArray()))
                .setBlobSize(7).setRangeOffset(0).setData(ByteString.copyFromUtf8("pic")).build();
        NativeLanceBlobCodec.requireResult(LanceBlobReadRequest.parseFrom(read.toByteArray()),
                LanceBlobReadResult.parseFrom(page.toByteArray()));
        var tail = read.toBuilder().setRangeOffset(3).setRangeLength(4).build();
        NativeLanceBlobCodec.requireResult(tail, page.toBuilder().setRangeOffset(3)
                .setData(ByteString.copyFromUtf8("ture")).setEof(true).build());
        NativeLanceBlobCodec.requireResult(read.toBuilder().setRangeOffset(7).setRangeLength(0).build(),
                page.toBuilder().setRangeOffset(7).clearData().setEof(true).build());
        var nullPlan = plan.toBuilder().setIsNull(true).clearBlobDescriptor().build();
        NativeLanceBlobCodec.requirePlan(selection, nullPlan);
        var empty = plan.toBuilder().setBlobDescriptor(plan.getBlobDescriptor().toBuilder().setLength(0)).build();
        NativeLanceBlobCodec.requireResult(read.toBuilder().setOriginalPlan(empty).setRangeOffset(0)
                        .setRangeLength(0).build(), page.toBuilder().setBlobSize(0).clearData().setEof(true)
                        .setPlanSha256(ProtocolChecksums.sha256(empty.toByteArray())).build());
        // Native admits at most a bounded descriptor closure per joined read, so a cell outside that bound must
        // be refused here instead of after a Worker round trip.
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireSelection(selection.toBuilder()
                .addDescriptorObjects(originalPayload).addDescriptorObjects(originalPayload)
                .addDescriptorObjects(originalPayload).build(), catalog))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bounded Native descriptor closure");
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireSelection(
                selection.toBuilder().clearDescriptorObjects().build(), catalog))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bounded Native descriptor closure");
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireSelection(
                selection.toBuilder().setCompleteDataObjects(0).build(), catalog))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bounded Native descriptor closure");
    }

    @Test
    void retainedMediaPreservesOriginalConnectorAllocationAndExactManagedRange() throws Exception {
        String route = Sha256Digests.sha256Hex("route");
        String root = "s3://bucket/db/table";
        String intent = Sha256Digests.sha256Hex("intent");
        var scope = new CatalogObjectMembership.Scope(route, root);
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        var manifest = receipt(scope, manifestPath, "manifest-v1", "manifest");
        var carrier = receipt(scope, "data/descriptor.lance", "carrier-v1", "header");
        var payload = receipt(scope, "_blobs/media.blob", "payload-v1", "xxpictureyy");
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 2),
                "tenant", "table", 1, root, 3, manifestPath, HexFormat.of().parseHex(manifest.sha256()),
                sha("physical").getDigest().toByteArray(), manifest.revision().sizeBytes(), "V2", intent, 1, route);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(2).setConfigurationFingerprint(sha("catalog"))
                .build();
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), manifest, 2,
                CatalogObjectMembership.verifyExact(scope,
                        List.of(new CatalogObjectMembership.Required(payload.uri(), 11),
                                new CatalogObjectMembership.Required(carrier.uri(), 6)).iterator(),
                        List.of(payload, carrier).iterator()).digest(scope));
        var exact = authority(scope, closure, Map.of(carrier.uri(), carrier, payload.uri(), payload));
        var snapshotRef = SourceSnapshotCodec.encode(snapshot, catalog);
        var bare = ScanPartitionDetail.newBuilder().setAcceptedSnapshot(snapshotRef).setPartitionId(4)
                .setPhysicalRows(3).setPhysicalSchemaSha256(snapshotRef.getPhysicalSchemaSha256())
                .setManifestSha256(snapshotRef.getManifestSha256()).build();
        var historical = NativeDatasetReadReceiptCodec.bind(bare, new NativeDatasetReadReceiptPort.Hydrated(snapshot,
                new NativeDatasetReadReceiptPort.Requirements(SourceRetentionIdentity.from(snapshot), 4, 3, List.of()),
                exact.selectAcceptedExactMembers(snapshot, List.of())));
        var req = DatasetPlanPartitionReadRequest.newBuilder().setManifestPartition(historical).setCatalog(catalog)
                .setBlobFieldId(0).setDeadlineEpochMs(1000).setMetadataBudgetBytes(NativeLanceBlobCodec.MAX_METADATA_BYTES)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader")).build();
        var observations = DatasetPlanPartitionReadResult.newBuilder().setSdkJoined(true)
                .setManifestPartition(historical)
                .setBlobField(BlobFieldReadRequirements.newBuilder().setFieldId(0)
                        .setSemanticSchemaV3Sha256(sha("semantic")))
                .addObjects(LancePartitionObjectRequirement.newBuilder().setRelativePath("data/descriptor.lance")
                        .setExpectedSizeBytes(6)).build();
        var admission = NativeDatasetReadPlanCodec.decodeBlobField(req, RuntimeCommandResponse.newBuilder()
                .setSuccess(true).setPayload(com.google.protobuf.Any.pack(observations)).build());
        var selection = NativeLanceBlobCodec.bind(snapshot, catalog, admission, 2, 55, exact)
                .toBuilder().setFieldName("payload").build();
        var plan = LanceBlobPlanResult.newBuilder().setSdkJoined(true).setFieldName("payload")
                .setSelectionSha256(ProtocolChecksums.sha256(selection.toByteArray()))
                .setBlobDescriptor(LanceBlobDescriptor.newBuilder()
                        .setPlacement(LanceBlobPlacement.LANCE_BLOB_PLACEMENT_MANAGED)
                        .setRelativePath("_blobs/media.blob").setObjectOffset(0).setLength(11)).build();
        var originalPayload = NativeLanceBlobCodec.hydratePayload(snapshot, selection, plan, exact);
        verifyRetainedBlobResult(snapshot, selection, plan, originalPayload);
        verifyExternalCarrier(snapshot, selection, plan, originalPayload);
        var media = org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput.newBuilder()
                .setSelection(selection).setOriginalPlan(plan).setPayload(originalPayload)
                .setDestinationColumn("payload").setExecutionId("query").setRangeOffset(2).setRangeLength(7)
                .setRangeSha256(sha("picture")).setSourceHoldId(
                        org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia("query").id())
                .build();
        var output = new org.pangrova.connector.api.metadata.NativeWriteAllocation(root,
                org.pangrova.connector.api.enums.NativeWriteOperation.APPEND, snapshot.version(), new byte[32],
                "write", "_pangrova/write-staging/write", "generation", List.of("payload"));
        var field = new org.apache.arrow.vector.types.pojo.Field("payload",
                new org.apache.arrow.vector.types.pojo.FieldType(true,
                        new org.apache.arrow.vector.types.pojo.ArrowType.Struct(), null,
                        Map.of("ARROW:extension:name", "lance.blob.v2")), List.of(
                        org.apache.arrow.vector.types.pojo.Field.nullable("data",
                                new org.apache.arrow.vector.types.pojo.ArrowType.LargeBinary()),
                        org.apache.arrow.vector.types.pojo.Field.nullable("uri",
                                new org.apache.arrow.vector.types.pojo.ArrowType.Utf8())));
        var allocated = org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.freeze(output,
                new org.apache.arrow.vector.types.pojo.Schema(List.of(field)), 1, 8192, 16384, 8);
        var write = org.pangrova.protocol.v2.WriteOutputBinding.newBuilder().setLance(
                org.pangrova.protocol.v2.LanceWriteBinding.newBuilder().setCatalog(catalog)
                        .setOperation(org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                        .setBaseSnapshot(snapshotRef).setOriginalInputAllocation(
                                org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.encode(allocated)))
                .build();
        var bound = org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.attachRetainedMedia(write, media);
        assertThat(org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.matchesConnectorAllocation(
                allocated, bound.getLance())).isTrue();
        var reopened = LanceOriginalInputCohort.retainedMedia(bound.toByteArray()).orElseThrow();
        assertThat(SourceRetentionIdentity.from(reopened.source())).isEqualTo(SourceRetentionIdentity.from(snapshot));
        assertThat(reopened.owner().id()).isEqualTo(media.getSourceHoldId());
        assertThat(reopened.column()).isEqualTo("payload");
        assertThat(reopened.wire().getRangeSha256()).isEqualTo(sha("picture"));
        assertThat(reopened.wire().getPayload()).isEqualTo(originalPayload);

        // The inline cell is "ead" at offset 1 of "header". Copy only the last two bytes of that cell.
        var inlinePlan = plan.toBuilder().setBlobDescriptor(LanceBlobDescriptor.newBuilder()
                .setPlacement(LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE)
                .setRelativePath("data/descriptor.lance").setObjectOffset(1).setLength(3)).build();
        var inlinePayload = NativeLanceBlobCodec.hydratePayload(snapshot, selection, inlinePlan, exact);
        var inline = media.toBuilder().setOriginalPlan(inlinePlan).setPayload(inlinePayload)
                .setRangeOffset(1).setRangeLength(2).setRangeSha256(sha("ad")).build();
        var copied = OriginalArrowInputAllocationCodec.attachRetainedMedia(write, inline);
        assertThat(LanceOriginalInputCohort.retainedMedia(copied.toByteArray()).orElseThrow().wire())
                .isEqualTo(inline);
        var changed = inlinePayload.toBuilder()
                .setRevision(inlinePayload.getRevision().toBuilder().setVersionId("replacement")).build();
        assertThatThrownBy(() -> OriginalArrowInputAllocationCodec.attachRetainedMedia(write,
                inline.toBuilder().setPayload(changed).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("descriptor DATA receipt");
        assertThatThrownBy(() -> OriginalArrowInputAllocationCodec.attachRetainedMedia(write,
                inline.toBuilder().setRangeLength(3).build())).isInstanceOf(IllegalArgumentException.class);
    }

    private static void verifyExternalCarrier(AcceptedSourceSnapshot snapshot,
            org.pangrova.protocol.v2.LanceBlobSelection selection, LanceBlobPlanResult plan,
            org.pangrova.protocol.v2.LanceReadObjectReceipt original) {
        var external = plan.getBlobDescriptor().toBuilder()
                .setPlacement(LanceBlobPlacement.LANCE_BLOB_PLACEMENT_EXTERNAL)
                .setRetainedReceiptSha256(ProtocolChecksums.sha256(original.toByteArray())).build();
        var observed = plan.toBuilder().setBlobDescriptor(external).build();
        NativeLanceBlobCodec.requirePlan(selection, observed);
        NativeLanceBlobCodec.requirePayload(snapshot, external, original);
        assertThat(NativeLanceBlobCodec.isRetainedCopySource(selection, external)).isFalse();
        verifyRetainedBlobResult(snapshot, selection, observed, original);
        var replacement = original.toBuilder().setRevision(original.getRevision().toBuilder()
                .setVersionId("payload-v2")).build();
        assertThatThrownBy(() -> NativeLanceBlobCodec.requirePayload(snapshot, external, replacement))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("immutable receipt");
        for (var invalid : List.of(external.toBuilder().clearRetainedReceiptSha256(),
                external.toBuilder().setPlacement(LanceBlobPlacement.LANCE_BLOB_PLACEMENT_MANAGED),
                external.toBuilder().setRelativePath("data/input.lance"), external.toBuilder().setBaseId(0),
                external.toBuilder().setLength(0))) {
            assertThatThrownBy(() -> NativeLanceBlobCodec.requirePlan(selection,
                    observed.toBuilder().setBlobDescriptor(invalid).build()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static void verifyRetainedBlobResult(AcceptedSourceSnapshot snapshot,
            org.pangrova.protocol.v2.LanceBlobSelection selection, LanceBlobPlanResult plan,
            org.pangrova.protocol.v2.LanceReadObjectReceipt originalPayload) {
        var read = org.pangrova.protocol.v2.RetainedBlobReadDetail.newBuilder().setPlanNodeId("retained_blob")
                .setDatasetManifestSha256(sha("dataset-manifest").getDigest())
                .setOutputSchema(RetainedBlobReadContract.outputSchema())
                .setSelection(selection).setOriginalPlan(plan).setPayload(originalPayload)
                .setRangeOffset(2).setRangeLength(7).build();
        assertThat(SourceRetentionIdentity.from(RetainedBlobReadContract.requireSelection(read)))
                .isEqualTo(SourceRetentionIdentity.from(snapshot));
        var direct = RetainedBlobReadContract.plan(read);
        assertThat(RetainedBlobReadContract.requireDirectPlan(direct)).isEqualTo(read);
        verifyRetainedBlobTask(read, direct);
        var changedRoot = direct.getRelations(0).getRoot().toBuilder().setNames(3, "renamed");
        assertThatThrownBy(() -> RetainedBlobReadContract.requireDirectPlan(
                direct.toBuilder().setRelations(0, direct.getRelations(0).toBuilder().setRoot(changedRoot)).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RetainedBlobReadContract.requireDirectPlan(
                direct.toBuilder().addRelations(direct.getRelations(0)).build())).isInstanceOf(IllegalArgumentException.class);
        var eof = read.toBuilder().setRangeOffset(11).setRangeLength(0).build();
        assertThat(RetainedBlobReadContract.requireSelection(eof).version()).isEqualTo(snapshot.version());
        assertThat(RetainedBlobReadContract.requireSelection(
                read.toBuilder().setRangeLength(0).clearPayload().build()).version()).isEqualTo(snapshot.version());
        var nil = read.toBuilder().clearPayload().setRangeOffset(0).setRangeLength(0)
                .setOriginalPlan(plan.toBuilder().setIsNull(true).clearBlobDescriptor()).build();
        assertThat(RetainedBlobReadContract.requireSelection(nil).version()).isEqualTo(snapshot.version());
        for (var invalid : List.of(read.toBuilder().clearDatasetManifestSha256().build(),
                read.toBuilder().clearOutputSchema().build(),
                read.toBuilder().setExtentRoleSha256(sha("unrelated typed release").getDigest()).build(),
                eof.toBuilder().clearPayload().build(),
                read.toBuilder().setRangeOffset(11).build(), nil.toBuilder().setPayload(originalPayload).build(),
                nil.toBuilder().setRangeOffset(1).build(), read.toBuilder().setSelection(
                        selection.toBuilder().setFieldName("another")).build())) {
            assertThatThrownBy(() -> RetainedBlobReadContract.requireSelection(invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static void verifyRetainedBlobTask(org.pangrova.protocol.v2.RetainedBlobReadDetail read,
            io.substrait.proto.Plan direct) {
        var attempt = org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId("query").setTaskId("task")
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId("coordinator").setOwnerIncarnation("process").setFencingToken(1))
                .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("90bbde45-e0d8-4f69-a88b-5658f136cecc")
                        .setIncarnationId("a11dd062-4054-42a7-9779-ed12508bf42d")).build();
        var grant = org.pangrova.protocol.v2.StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                .setNativeMemoryBytes(16 * 1024 * 1024).setShuffleBufferBytes(128 * 1024)
                .setObjectStoreReadBytes(read.getSelection().getObjectReadBudgetBytes()).build();
        var planBytes = direct.toByteString();
        var request = org.pangrova.protocol.v2.TaskRequest.newBuilder().setAttempt(attempt).setResourceGrant(grant)
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader"))
                .setTaskKind(org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ)
                .setExecutionOptions(org.pangrova.protocol.v2.TaskExecutionOptions.newBuilder()
                        .setDirectResultOutput(true))
                .setDeadlineEpochMs(1000).setSubstraitPlan(planBytes)
                .setSubstraitPlanChecksum(ProtocolChecksums.sha256(planBytes.toByteArray())).build();
        var catalog = read.getSelection().getAcceptedSnapshot().getCatalog();
        var manifest = read.getDatasetManifestSha256();
        assertThat(RetainedBlobReadContract.requireSelectedTask(request, manifest, catalog)).isEqualTo(read);
        verifyRetainedBlobProof(request, read);
        assertThatThrownBy(() -> RetainedBlobReadContract.requireSelectedTask(request, sha("other").getDigest(), catalog))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RetainedBlobReadContract.requireSelectedTask(request, manifest,
                CatalogExecutionBinding.getDefaultInstance())).isInstanceOf(IllegalArgumentException.class);
        for (var invalid : List.of(request.toBuilder().setResourceGrant(grant.toBuilder()
                        .setObjectStoreReadBytes(grant.getObjectStoreReadBytes() - 1)).build(),
                request.toBuilder().setResourceGrant(grant.toBuilder().setObjectStoreWriteBytes(1)).build(),
                request.toBuilder().setResourceGrant(grant.toBuilder().setShuffleBufferBytes(4)).build(),
                request.toBuilder().setAttempt(attempt.toBuilder().clearWorkerExecutionIdentity()).build(),
                request.toBuilder().setAttempt(attempt.toBuilder().setPartitionId(1)).build(),
                request.toBuilder().clearExecutionOptions().build(),
                request.toBuilder().setSecurity(request.getSecurity().toBuilder().setTenantId("other")).build())) {
            assertThatThrownBy(() -> RetainedBlobReadContract.requireSelectedTask(invalid, manifest, catalog))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static void verifyRetainedBlobProof(org.pangrova.protocol.v2.TaskRequest task,
            org.pangrova.protocol.v2.RetainedBlobReadDetail read) {
        var wire = org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.request(task, read);
        var facts = org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.facts(read);
        var reply = org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.reply(wire, facts);
        assertThat(org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.requireReply(wire, reply))
                .isEqualTo(facts);
        var changed = facts.toBuilder().setDatasetManifestSha256(sha("new-version").getDigest()).build();
        assertThatThrownBy(() -> org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.reply(wire, changed))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.requireReply(
                wire, reply.toBuilder().setRequestSha256(sha("different-request").getDigest()).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.require(
                wire.toBuilder().setFileBytes(1).build())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.require(
                wire.toBuilder().setRole(org.pangrova.protocol.http.TaskFileCustodyRequest.Role.HISTORY_READ)
                        .build())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void independentOssPartitionMetadataUsesItsOriginalReadOwner() throws Exception {
        String route = Sha256Digests.sha256Hex("fixture-oss-route");
        String root = "oss://bucket/db/table";
        String intent = Sha256Digests.sha256Hex("fixture-oss-intent");
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        var scope = new CatalogObjectMembership.Scope(route, root);
        var manifest = receipt(scope, manifestPath, "manifest-v1", "manifest", StorageType.OSS);
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 2),
                "tenant", "table", 1, root, 3, manifestPath, HexFormat.of().parseHex(manifest.sha256()),
                sha("physical").getDigest().toByteArray(), manifest.revision().sizeBytes(), "V2", intent, 2, route);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(2)
                .setConfigurationFingerprint(sha("catalog")).build();
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), manifest, 0,
                CatalogObjectMembership.verifyExact(scope, List.<CatalogObjectMembership.Required>of().iterator(),
                        List.<CatalogObjectMembership.ExactReceipt>of().iterator()).digest(scope));
        var accepted = SourceSnapshotCodec.encode(snapshot, catalog);
        var owner = org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner.newBuilder()
                .setExecutionId("query").setControlEpoch(1).setWorkerId("worker")
                .setWorker(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002"))
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("incarnation").setFencingToken(1)).build();
        var request = DatasetScanPartitionsRequest.newBuilder().setCatalog(catalog).setAcceptedSnapshot(accepted)
                .setDatasetUri(root).setVersion(snapshot.version())
                .setPhysicalSchemaSha256(accepted.getPhysicalSchemaSha256())
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader"))
                .setOriginalOssSelectedOwner(owner).setPageSize(64).setHasCursor(true)
                .setAfterPartitionId(7).setDeadlineEpochMs(1000);
        NativeRetainedManifestScan.attachQualifiedOssSelected(request, snapshot, closure, 4096);
        var scan = DatasetScanPartitionsRequest.parseFrom(request.build().toByteArray());
        assertThat(SourceRetentionIdentity.from(NativeRetainedManifestScan.requireQualifiedOssSelectedMode(scan)))
                .isEqualTo(SourceRetentionIdentity.from(snapshot));
        assertThat(scan.getRetainedManifest().getRevision().getVersionId()).isEqualTo("manifest-v1");
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireMode(scan, snapshot))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireQualifiedOssBlobMode(scan))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeRetainedManifestScan.requireQualifiedOssSelectedMode(
                scan.toBuilder().setPageSize(257).build())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void originalOssBlobSelectionReopensSameReceiptAndJoinedRange() throws Exception {
        String route = Sha256Digests.sha256Hex("fixture-oss-route");
        String root = "oss://bucket/db/table";
        String intent = Sha256Digests.sha256Hex("fixture-oss-intent");
        String manifestPath = "_pangrova/prepared/" + intent + ".manifest";
        var scope = new CatalogObjectMembership.Scope(route, root);
        var manifest = receipt(scope, manifestPath, "manifest-v1", "manifest", StorageType.OSS);
        var carrier = receipt(scope, "data/descriptor.lance", "carrier-v1", "header", StorageType.OSS);
        var payload = receipt(scope, "data/media.blob", "payload-v1", "xxpictureyy", StorageType.OSS);
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 2),
                "tenant", "table", 1, root, 3, manifestPath, HexFormat.of().parseHex(manifest.sha256()),
                sha("physical").getDigest().toByteArray(), manifest.revision().sizeBytes(), "V2", intent, 2, route);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(2)
                .setConfigurationFingerprint(sha("catalog")).build();
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot), manifest, 2,
                CatalogObjectMembership.verifyExact(scope,
                        List.of(new CatalogObjectMembership.Required(carrier.uri(), 6),
                                new CatalogObjectMembership.Required(payload.uri(), 11)).iterator(),
                        List.of(carrier, payload).iterator()).digest(scope));
        var exact = authority(scope, closure, Map.of(carrier.uri(), carrier, payload.uri(), payload));
        var snapshotRef = SourceSnapshotCodec.encode(snapshot, catalog);
        var bare = ScanPartitionDetail.newBuilder().setAcceptedSnapshot(snapshotRef)
                .setPartitionId(4).setPhysicalRows(3).setPhysicalSchemaSha256(snapshotRef.getPhysicalSchemaSha256())
                .setManifestSha256(snapshotRef.getManifestSha256()).build();
        var noObjects = new NativeDatasetReadReceiptPort.Requirements(SourceRetentionIdentity.from(snapshot),
                4, 3, List.of());
        var historical = NativeDatasetReadReceiptCodec.bind(bare, new NativeDatasetReadReceiptPort.Hydrated(
                snapshot, noObjects, exact.selectAcceptedExactMembers(snapshot, List.of())));
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId("owner").setOwnerIncarnation("incarnation")
                .setFencingToken(1).build();
        var target = org.pangrova.protocol.v2.LanceOssBlobReadTarget.newBuilder().setWorkerId("worker")
                .setWorker(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")).build();
        var security = SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader").build();
        var selectField = DatasetPlanPartitionReadRequest.newBuilder().setManifestPartition(historical)
                .setCatalog(catalog).setBlobFieldId(0).setDeadlineEpochMs(1000)
                .setMetadataBudgetBytes(NativeLanceBlobCodec.MAX_METADATA_BYTES).setSecurity(security)
                .setOriginalOssBlobOwner(org.pangrova.protocol.v2.LanceOssBlobManifestOwner.newBuilder()
                        .setExecutionId("query").setExecutionOwner(owner).setControlEpoch(1).setTarget(target)).build();
        verifyOriginalOssLocation(snapshot, closure, selectField, bare);
        var observations = DatasetPlanPartitionReadResult.newBuilder().setSdkJoined(true)
                .setManifestPartition(historical)
                .setBlobField(BlobFieldReadRequirements.newBuilder().setFieldId(0)
                        .setSemanticSchemaV3Sha256(sha("semantic")))
                .addObjects(LancePartitionObjectRequirement.newBuilder().setRelativePath("data/descriptor.lance")
                        .setExpectedSizeBytes(6)).build();
        var reply = RuntimeCommandResponse.newBuilder().setSuccess(true)
                .setPayload(com.google.protobuf.Any.pack(observations)).build();
        var selected = selectField.toBuilder().clearBlobFieldId().clearOriginalOssBlobOwner()
                .addPhysicalProjection("id").setOriginalOssSelectedOwner(
                        org.pangrova.protocol.v2.LanceOssSelectedPartitionPlanOwner.newBuilder()
                                .setExecutionId("query").setExecutionOwner(owner).setControlEpoch(1)
                                .setWorkerId(target.getWorkerId()).setWorker(target.getWorker())).build();
        var selectedReply = reply.toBuilder().setPayload(com.google.protobuf.Any.pack(observations.toBuilder()
                .clearBlobField().addPhysicalProjection("id").build())).build();
        var selectedRequirements = NativeDatasetReadPlanCodec.decodeQualifiedOssSelected(selected, selectedReply);
        assertThat(selectedRequirements.partitionId()).isEqualTo(4);
        assertThat(selectedRequirements.objects()).containsExactly(
                new NativeDatasetReadReceiptPort.ObjectRequirement("data/descriptor.lance", 6));
        assertThatThrownBy(() -> NativeDatasetReadPlanCodec.requireRequest(selected))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeDatasetReadPlanCodec.decodeQualifiedOssSelected(selected, reply))
                .isInstanceOf(IllegalArgumentException.class);
        var admission = NativeDatasetReadPlanCodec.decodeQualifiedOssBlobField(selectField, reply);
        var selection = NativeLanceBlobCodec.bindQualifiedOssBlob(snapshot, catalog, admission, 2, 55, exact);
        assertThat(selection.getManifest().getRevision().getProvider())
                .isEqualTo(org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        var planRequest = LanceBlobPlanRequest.newBuilder().setSelection(selection).setCatalog(catalog)
                .setSecurity(security).setExecutionId("query").setExecutionOwner(owner)
                .setControlEpoch(1).setDeadlineEpochMs(1000).setOriginalOssBlobTarget(target).build();
        assertThat(NativeLanceBlobCodec.requireQualifiedOssRequest(planRequest).membershipId()).isEqualTo(intent);
        var plan = LanceBlobPlanResult.newBuilder().setSdkJoined(true)
                .setSelectionSha256(ProtocolChecksums.sha256(selection.toByteArray()))
                .setBlobDescriptor(LanceBlobDescriptor.newBuilder()
                        .setPlacement(LanceBlobPlacement.LANCE_BLOB_PLACEMENT_PACKED)
                        .setRelativePath("data/media.blob").setObjectOffset(2).setLength(7)).build();
        var originalPayload = NativeLanceBlobCodec.hydratePayload(snapshot, selection, plan, exact);
        assertThat(originalPayload.getRevision()).isEqualTo(
                org.pangrova.protocol.storage.ObjectRevisionCodec.encode(payload.revision()));
        var read = LanceBlobReadRequest.newBuilder().setSelection(selection).setCatalog(catalog)
                .setSecurity(security).setExecutionId("query").setExecutionOwner(owner)
                .setControlEpoch(1).setDeadlineEpochMs(1000).setOriginalPlan(plan).setPayload(originalPayload)
                .setRangeOffset(3).setRangeLength(4).setOriginalOssBlobTarget(target).build();
        var result = LanceBlobReadResult.newBuilder().setSdkJoined(true).setSelectionSha256(plan.getSelectionSha256())
                .setPlanSha256(ProtocolChecksums.sha256(plan.toByteArray()))
                .setBlobSize(7).setRangeOffset(3).setData(ByteString.copyFromUtf8("ture")).setEof(true).build();
        NativeLanceBlobCodec.requireQualifiedOssResult(read, result);
    }

    private static void verifyOriginalOssLocation(AcceptedSourceSnapshot snapshot, AcceptedSourceClosure closure,
            DatasetPlanPartitionReadRequest context, ScanPartitionDetail partition) {
        var original = partition.getAcceptedSnapshot();
        var scan = DatasetScanPartitionsRequest.newBuilder().setCatalog(context.getCatalog())
                .setSecurity(context.getSecurity()).setDatasetUri(original.getDatasetUri())
                .setVersion(original.getVersion()).setPhysicalSchemaSha256(original.getPhysicalSchemaSha256())
                .setAcceptedSnapshot(original).setPageSize(1).setDeadlineEpochMs(context.getDeadlineEpochMs())
                .setOriginalOssBlobOwner(context.getOriginalOssBlobOwner())
                .setOriginalOssBlobLocation(org.pangrova.protocol.v2.LanceOssBlobLocationRequest.newBuilder()
                        .setRowOrdinal(2).setExpectedRows(3).setMaxFragments(4));
        NativeRetainedManifestScan.attachQualifiedOssBlob(scan, snapshot, closure, 4096);
        var location = org.pangrova.protocol.v2.LanceOssBlobLocationResult.newBuilder().setRowOrdinal(2)
                .setPhysicalOffset(2).setInspectedFragments(1).build();
        var result = DatasetScanPartitionsResult.newBuilder().setVersion(original.getVersion())
                .setAcceptedSnapshot(original).setManifestSha256(original.getManifestSha256())
                .setPhysicalSchemaSha256(original.getPhysicalSchemaSha256()).setTotalPartitions(1)
                .addPartitions(partition.toBuilder().setVisibleRows(3)).setOriginalOssBlobLocation(location)
                .setRetainedManifest(scan.getRetainedManifest()).setRetainedMetadataReadBytes(snapshot.manifestSize())
                .build();
        var reply = RuntimeCommandResponse.newBuilder().setSuccess(true)
                .setPayload(com.google.protobuf.Any.pack(result)).build();
        var received = NativeRetainedManifestScan.observation(scan.build(), reply);
        assertThat(received.blobLocation()).contains(location);
        assertThat(received.consumedBytes()).isEqualTo(snapshot.manifestSize());
    }

    private static CatalogObjectMembership.ExactReceipt receipt(CatalogObjectMembership.Scope scope,
            String path, String version, String value) {
        return receipt(scope, path, version, value, StorageType.S3);
    }

    private static CatalogObjectMembership.ExactReceipt receipt(CatalogObjectMembership.Scope scope,
            String path, String version, String value, StorageType provider) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return new CatalogObjectMembership.ExactReceipt(scope.tableRoot() + "/" + path,
                new ExactObjectRevision(provider, scope.namespaceId(), "db/table/" + path, version, bytes.length),
                Sha256Digests.sha256Hex(value));
    }

    private static org.pangrova.protocol.v2.Checksum sha(String text) {
        return ProtocolChecksums.sha256(text.getBytes(StandardCharsets.UTF_8));
    }

    private static SourceExactClosureAuthority authority(CatalogObjectMembership.Scope scope,
            AcceptedSourceClosure closure, Map<String, CatalogObjectMembership.ExactReceipt> receipts) {
        return (SourceExactClosureAuthority) Proxy.newProxyInstance(
                SourceExactClosureAuthority.class.getClassLoader(), new Class<?>[] {SourceExactClosureAuthority.class},
                (proxy, method, args) -> {
                    if (!method.getName().equals("selectAcceptedExactMembers")) throw new UnsupportedOperationException();
                    @SuppressWarnings("unchecked")
                    var keys = (List<CatalogObjectMembership.Required>) args[1];
                    var selected = keys.stream().map(key -> receipts.get(key.uri())).toList();
                    var digest = CatalogObjectMembership.verifyExact(scope, keys.iterator(), selected.iterator())
                            .digest(scope);
                    return new SourceExactClosureAuthority.SelectedMembers(closure, selected, digest);
                });
    }
}
