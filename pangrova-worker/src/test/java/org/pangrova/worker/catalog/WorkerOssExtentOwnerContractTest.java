package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.LanceBlobExtentSuccessorParent;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobAppendBase;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobExtentSuccessorWitness;
import org.pangrova.protocol.v2.LanceBlobLegacyMemberOrigin;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.OssExecutionSettings;
import org.pangrova.protocol.v2.QualifiedLanceOssSelectedRead;
import org.pangrova.protocol.v2.SecurityContext;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerOssExtentOwnerContractTest {
    private static final String URI = "oss://bucket/db/t";
    private static final String SCOPE = Sha256Digests.sha256Hex("provider");
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setCatalogIncarnationId("incarnation").setCatalogRevision(3)
            .setConnectorProvider("lance").setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();

    @Test
    void privateOssLeaseUsesActualTypedFirstConversionAndSuccessorBeforeProviderAcquisition() {
        var first = stage(legacyParent());
        var next = stage(extentParent());
        WorkerCatalogRuntime.requireOriginalOssBlobStageParent(first);
        WorkerCatalogRuntime.requireOriginalOssBlobStageParent(next);
        var legacy = first.getInput().toBuilder().setClosureProfileValue(0)
                .setAppendBase(first.getInput().getAppendBase().toBuilder().clearLegacyOrigins()).build();
        WorkerCatalogRuntime.requireOriginalOssBlobStageParent(first.toBuilder().setClosureProfileValue(0)
                .setInput(legacy).build());
        for (var request : List.of(first, next)) {
            for (var invalid : List.of(request.toBuilder().setDatasetUri("oss://bucket/db/other").build(),
                    request.toBuilder().setExactRevisionScopeSha256(digest("other scope")).build(),
                    request.toBuilder().setSecurity(request.getSecurity().toBuilder().setTenantId("other")).build(),
                    request.toBuilder().setRequestSha256(digest("other input")).build(),
                    request.toBuilder().setInput(request.getInput().toBuilder().clearAppendBase()).build())) {
                assertThatThrownBy(() -> WorkerCatalogRuntime.requireOriginalOssBlobStageParent(invalid))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void exactOriginalSelectedOssTaskLeaseCannotBorrowS3TensorOrOtherTaskScope() {
        var source = extentParent().getSnapshot();
        var task = digest("task");
        var marker = QualifiedLanceOssSelectedRead.newBuilder().setTaskSha256(task)
                .setScopeSha256(source.getExactRevisionScopeSha256()).build();
        var storage = ObjectStoreExecutionBinding.newBuilder().setCatalog(CATALOG).setTenantId("tenant")
                .setOss(OssExecutionSettings.getDefaultInstance()).setQualifiedLanceOssSelectedRead(marker).build();
        NativeLanceOssSelectedReadTask.requireExtentOssTaskLease(source, storage, task);
        for (var invalid : List.of(storage.toBuilder().clearOss().build(),
                storage.toBuilder().setTenantId("other").build(),
                storage.toBuilder().clearQualifiedLanceOssSelectedRead().build(),
                storage.toBuilder().setQualifiedLanceOssSelectedRead(marker.toBuilder()
                        .setTaskSha256(digest("other task"))).build(),
                storage.toBuilder().setQualifiedLanceOssSelectedRead(marker.toBuilder()
                        .setScopeSha256(digest("other scope"))).build(),
                storage.toBuilder().setQualifiedLanceOssSelectedRead(marker.toBuilder()
                        .setTensorAcceptanceSha256(digest("tensor"))).build())) {
            assertThatThrownBy(() -> NativeLanceOssSelectedReadTask.requireExtentOssTaskLease(source, invalid, task))
                    .isInstanceOf(SecurityException.class);
        }
    }

    private static LanceBlobStageControlRequest stage(LanceBlobAppendBase parent) {
        var intent = digest("new publication");
        var input = LanceBlobStageInputRequest.newBuilder().setClosureProfileValue(2)
                .setPublicationIntentSha256(intent).setTransactionUuid(ByteString.copyFrom(new byte[16]))
                .setTimestampNanos(10).setStageBytes(65536).setMetadataBytes(2 * 1024 * 1024)
                .setRows(2).setInputObjectBytes(16).setAllocation(OriginalArrowInputAllocation.newBuilder()
                        .setMaximumRows(4096)).setAppendBase(parent).build();
        var stage = LanceBlobStageControlRequest.newBuilder().setClosureProfileValue(2).setCatalog(CATALOG)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader"))
                .setExecutionId("query").setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("process").setFencingToken(1)).setControlEpoch(1).setDeadlineEpochMs(1000)
                .setInvocationId("a".repeat(32)).setRequestSha256(ProtocolChecksums.sha256(input.toByteArray())
                        .getDigest()).setPublicationIntentSha256(intent).setDatasetUri(URI)
                .setExactRevisionScopeSha256(ByteString.fromHex(SCOPE)).setInput(input);
        if (parent.getClosureProfileValue() == 2) {
            stage.setExtentSuccessorWitness(LanceBlobExtentSuccessorWitness.getDefaultInstance());
        }
        return stage.build();
    }

    private static LanceBlobAppendBase legacyParent() {
        var source = source(1);
        var manifest = receipt(source.manifestRelativePath(), 64, "manifest");
        var data = receipt("data/original.lance", 200, "old data");
        var scope = new CatalogObjectMembership.Scope(SCOPE, URI);
        var complete = CatalogObjectMembership.retained(scope, List.of(data.toMembershipReceipt(scope)).iterator());
        var membership = ProtocolChecksums.sha256(new byte[0]).toBuilder()
                .setDigest(ByteString.fromHex(complete.digest(scope))).build();
        return LanceBlobAppendBase.newBuilder().setSnapshot(SourceSnapshotCodec.encode(source, CATALOG))
                .setRows(256).setBlobFieldId(0).setFieldRowsSha256(digest("rows"))
                .setSemanticSchemaSha256(digest("semantic")).setReceipts(LancePartitionReadReceipts.newBuilder()
                        .setManifest(wire(source.manifestRelativePath(), manifest))
                        .addObjects(wire("data/original.lance", data))
                        .setSelectedMembershipSha256(membership).setCompleteMembershipSha256(membership)
                        .setCompleteDataObjects(1)).addLegacyOrigins(LanceBlobLegacyMemberOrigin.newBuilder()
                        .setRelativePath("data/original.lance").setRole(3).setCreatedVersion(1)
                        .setCreatedIntentSha256(ByteString.fromHex(source.membershipId()))).build();
    }

    private static LanceBlobAppendBase extentParent() {
        var source = source(2);
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(2).setRows(256)
                .setSourceScopeSha256(ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(source)))
                .setPublicationIntentSha256(ByteString.fromHex(source.membershipId())).setBlobFieldId(0)
                .setDataObjects(1).setDataBytes(200).setRowRootSha256(digest("rows"))
                .setMemberRootSha256(digest("members")).setPackIndexSha256(digest("index"))
                .setPackIndexBytes(64).setPackBytes(4096).setPackSha256(digest("pack")).build();
        var pack = receipt("_pangrova/blob-extents/" + source.membershipId() + "/"
                + Sha256Digests.sha256Hex("pack") + ".bin", 4096, "pack");
        return LanceBlobExtentSuccessorParent.original(source, AcceptedSourceClosure.extentPack(source,
                receipt(source.manifestRelativePath(), 64, "manifest"), root, pack),
                digest("semantic"), CATALOG).wire();
    }

    private static AcceptedSourceSnapshot source(long version) {
        String intent = Sha256Digests.sha256Hex("accepted " + version);
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 1, URI, version, "_pangrova/prepared/" + intent + ".manifest",
                digest("manifest").toByteArray(), digest("schema").toByteArray(), 64, "V2", intent, 3, SCOPE);
    }

    private static CatalogObjectMembership.ExactReceipt receipt(String path, long bytes, String content) {
        return new CatalogObjectMembership.ExactReceipt(URI + "/" + path, new ExactObjectRevision(
                StorageType.OSS, SCOPE, "db/t/" + path, "actual-fixture-version", bytes),
                Sha256Digests.sha256Hex(content));
    }

    private static LanceReadObjectReceipt wire(String path, CatalogObjectMembership.ExactReceipt receipt) {
        return LanceReadObjectReceipt.newBuilder().setRelativePath(path)
                .setRevision(ObjectRevisionCodec.encode(receipt.revision()))
                .setContentSha256(ProtocolChecksums.sha256(new byte[0]).toBuilder()
                        .setDigest(ByteString.fromHex(receipt.sha256()))).build();
    }

    private static ByteString digest(String value) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(value));
    }
}
