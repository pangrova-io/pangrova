// SPDX-License-Identifier: Apache-2.0
package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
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

    private static LanceClosedDataFile object(String key) {
        return LanceClosedDataFile.newBuilder().setObjectKey(key).setVersionId("version1").setSizeBytes(32)
                .setSha256(ByteString.copyFromUtf8("d".repeat(32))).build();
    }
}
