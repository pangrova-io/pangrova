package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.MaterializationDirectory;
import org.pangrova.protocol.meta.v1.MaterializationHead;
import org.pangrova.protocol.meta.v1.MaterializationSourceTable;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class MaterializationAuthorityClientTest {
    private static final Instant NOW = Instant.ofEpochSecond(300);

    @Test
    void directoryRetainsExactGenerationAndOriginalSourceIdentity() throws Exception {
        var result = MaterializationAuthorityClient.decode(directory(head()), NOW);
        assertEquals(1, result.size());
        assertEquals(new UUID(1, 2), result.get(0).generation());
        assertEquals("exact-version", result.get(0).publication().versionId());
        assertEquals("35".repeat(32), result.get(0).contentSha256());
        assertEquals(new UUID(2, 3), result.get(0).sources().get(0).tableUuid());
        assertThrows(UnsupportedOperationException.class, result::clear);
        assertThrows(UnsupportedOperationException.class, result.get(0).sources()::clear);
    }

    @Test
    void changedIdentityIncompleteHeadAndTornDirectoryFailClosed() throws Exception {
        var original = head();
        malformed(directory(original).toBuilder().clearPublicationRevision().build());
        malformed(directory(original.toBuilder().clearSuspended().build()));
        malformed(directory(original.toBuilder().clearSources().build()));
        malformed(directory(original.toBuilder().addSources(original.getSources(0)).build()));
        malformed(directory(original.toBuilder().setGenerationId(id(0, 0)).build()));
        malformed(directory(original.toBuilder().setPublishedAt(MetaWireCodec.encodeInstant(NOW.plusSeconds(1)))
                .build()));
        malformed(directory(original).toBuilder().addRows(original.toBuilder().setName("z")).build());
        malformed(directory(original).toBuilder().addRows(original.toBuilder().setGenerationId(id(3, 4))).build());
        malformed(directory(original).toBuilder().addRows(original.toBuilder().setName("a")
                .setGenerationId(id(3, 4))).build());
    }

    private static void malformed(MaterializationDirectory reply) {
        assertThrows(IllegalArgumentException.class, () -> MaterializationAuthorityClient.decode(reply, NOW));
    }

    private static MaterializationDirectory directory(MaterializationHead row) {
        return MaterializationDirectory.newBuilder().setPublicationRevision(3).addRows(row).build();
    }

    private static ByteString id(long most, long least) {
        return ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putLong(most).putLong(least).array());
    }

    private static MaterializationHead head() throws Exception {
        var original = new ExactObjectRevision(StorageType.S3, "77".repeat(32), "private/publication",
                "exact-version", 128);
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            ImmutableRootRefCodec.writeObject(out, new ObjectRef(original, "35".repeat(32)));
        }
        return MaterializationHead.newBuilder().setCatalog("lake").setCatalogIncarnation("lake-1")
                .setName("revenue").setSchema("sales").setGenerationId(id(1, 2)).setDefinitionRevision(1)
                .setPublishedAt(MetaWireCodec.encodeInstant(NOW)).setSuspended(false)
                .setCanonicalPublicationRef(ByteString.copyFrom(buffer.toByteArray()))
                .addSources(MaterializationSourceTable.newBuilder().setCatalog("lake")
                        .setCatalogIncarnation("lake-1").setSchema("raw").setTable("orders").setTableUuid(id(2, 3)))
                .build();
    }
}
