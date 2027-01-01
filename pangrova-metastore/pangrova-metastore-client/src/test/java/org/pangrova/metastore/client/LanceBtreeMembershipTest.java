// SPDX-License-Identifier: Apache-2.0
package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import java.io.DataInputStream;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.OrdinaryLanceScalarPin;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceScalarIndexReadSelection;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.meta.v1.LanceClosedDataFile;
import org.pangrova.protocol.meta.v1.LanceDeclarationObservation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class LanceBtreeMembershipTest {
    @Test
    void originalManifestSelectsOneIndexDirectoryAndNeverGrantsIndexObjectsAsData() {
        String fingerprint = "01".repeat(32);
        String scope = "02".repeat(32);
        String base = "files.lance";
        String uri = "oss://bucket/" + base;
        String path = base + "/_pangrova/prepared/" + fingerprint + ".manifest";
        var manifest = new ExactReceipt("oss://bucket/" + path,
                new ExactObjectRevision(StorageType.OSS, scope, path, "version1", 42), "03".repeat(32));
        var head = new LanceDeclarationClient.Observed(1, 3, 2, 5, ByteString.copyFromUtf8("s".repeat(32)),
                ByteString.copyFromUtf8("declared"), UUID.randomUUID(), "files", uri, scope, "04".repeat(32),
                Optional.of(new LanceDeclarationClient.Parent(fingerprint, manifest)));
        var segment = LanceScalarIndexProposal.originalIndexId(fingerprint);
        var data = object(base + "/data/attempt-" + "ab".repeat(32) + ".lance");
        var index = object(base + "/_indices/" + segment + "/page_data.lance");
        var row = LanceDeclarationObservation.newBuilder().addDataFiles(data).addDataFiles(index).build();
        var selected = LanceDeclarationClient.exactMembers(head, row);
        assertEquals(1, selected.data().size());
        assertEquals(data.getObjectKey(), selected.data().get(0).revision().objectKey());
        assertEquals(1, selected.indexes().size());
        assertEquals(index.getObjectKey(), selected.indexes().get(0).revision().objectKey());
        for (var invalid : java.util.List.of(index, object(index.getObjectKey() + "/nested"),
                object(base + "/_indices/" + UUID.randomUUID() + "/page_data.lance"))) {
            assertThrows(io.grpc.StatusRuntimeException.class, () -> LanceDeclarationClient.exactMembers(
                    head, row.toBuilder().addDataFiles(invalid).build()));
        }
    }

    @Test
    void detachedBtreePinCannotBeReinterpretedAsAnOrdinaryS3Pin() {
        var pin = new OrdinaryLanceScalarPin(8, 2, 3, "ab".repeat(32), "cd".repeat(32), "ef".repeat(32), true);
        assertEquals(pin, OrdinaryLanceScalarPin.decode(pin.bytes()));
        var forged = pin.bytes().toByteArray();
        forged[4] = 3;
        assertThrows(IllegalArgumentException.class, () -> OrdinaryLanceScalarPin.decode(ByteString.copyFrom(forged)));
    }

    @Test
    void coordinatorAndWorkerCompareTheSameOriginalManifestDataAndIndexVersions() throws Exception {
        String fingerprint = "01".repeat(32), scope = "02".repeat(32), hash = "03".repeat(32);
        String base = "files.lance", root = "oss://bucket/" + base;
        String path = "_pangrova/prepared/" + fingerprint + ".manifest";
        var manifest = new ExactReceipt(root + "/" + path,
                new ExactObjectRevision(StorageType.OSS, scope, base + "/" + path, "version1", 42), hash);
        var head = new LanceDeclarationClient.Observed(1, 3, 2, 5, ByteString.copyFromUtf8("s".repeat(32)),
                ByteString.copyFromUtf8("declared"), UUID.randomUUID(), "files", root, scope, "04".repeat(32),
                Optional.of(new LanceDeclarationClient.Parent(fingerprint, manifest)));
        var segment = LanceScalarIndexProposal.originalIndexId(fingerprint);
        var files = LanceDeclarationObservation.newBuilder()
                .addDataFiles(object(base + "/data/attempt-" + "ab".repeat(32) + ".lance"))
                .addDataFiles(object(base + "/_indices/" + segment + "/page_data.lance")).build();
        var index = new LanceScalarRead.Btree(7, LanceDeclarationClient.exactMembers(head, files));
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogRevision(2)
                .setConnectorProvider("lance").setCatalogIncarnationId("incarnation")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(ByteString.copyFromUtf8("catalog"))).build();
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 2),
                "tenant", "files", 1, root, 2, path, HexFormat.of().parseHex(hash), head.schema().toByteArray(),
                42, "V2", fingerprint, 2, scope);
        var seal = Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(index.membershipSha256()))).build();
        var receipts = LancePartitionReadReceipts.newBuilder().addPhysicalProjection("id")
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(root, manifest))
                .setSelectedMembershipSha256(seal).setCompleteDataObjects(2).setCompleteMembershipSha256(seal);
        index.ordered().forEach(item -> receipts.addObjects(NativeDatasetReadReceiptCodec.encodeObject(root, item)));
        var selection = LanceScalarIndexReadSelection.newBuilder().setFieldId(7).setFieldName("id")
                .setEqualsI64(4).setPhysicalRows(5).setExactReadReceipts(receipts)
                .setSegmentUuid(ByteString.copyFrom(java.nio.ByteBuffer.allocate(16)
                        .putLong(segment.getMostSignificantBits()).putLong(segment.getLeastSignificantBits()).array()))
                .setAcceptedSnapshot(SourceSnapshotCodec.encode(source, catalog));
        var task = TaskRequest.newBuilder().setSecurity(SecurityContext.newBuilder().setTenantId("tenant"))
                .addSplits(DataSplit.newBuilder().setCatalog(catalog).setOpaqueLocation(root)
                        .setFileDetail(FileSplitDetail.newBuilder().setLanceScalarIndex(selection))).build();
        LanceBtreeReadEvidence.require(index, task);
        var worker = SourceCatalogIntentCodec.encode(out -> {
            out.writeLong(5);
            ImmutableRootRefCodec.writeObject(out, new ObjectRef(manifest.revision(), manifest.sha256()));
            out.writeShort(2);
            for (var receipt : java.util.List.of(index.members().data().get(0), index.members().indexes().get(0))) {
                ImmutableRootRefCodec.writeObject(out, new ObjectRef(receipt.revision(), receipt.sha256()));
            }
            out.writeInt(7);
            out.writeInt(1);
            out.writeInt(1);
        });
        LanceBtreeReadEvidence.require(task, new DataInputStream(new java.io.ByteArrayInputStream(worker)));
        worker[worker.length - 1] = 2;
        assertThrows(SecurityException.class, () -> LanceBtreeReadEvidence.require(task,
                new DataInputStream(new java.io.ByteArrayInputStream(worker))));
        var changed = files.toBuilder();
        changed.getDataFilesBuilder(1).setVersionId("version2");
        var replaced = new LanceScalarRead.Btree(7, LanceDeclarationClient.exactMembers(head, changed.build()));
        assertThrows(SecurityException.class, () -> LanceBtreeReadEvidence.require(replaced, task));
        assertThrows(SecurityException.class, () -> LanceBtreeReadEvidence.require(
                new LanceScalarRead.Btree(8, index.members()), task));
    }

    private static LanceClosedDataFile object(String key) {
        return LanceClosedDataFile.newBuilder().setObjectKey(key).setVersionId("version1").setSizeBytes(32)
                .setSha256(ByteString.copyFromUtf8("d".repeat(32))).build();
    }
}
