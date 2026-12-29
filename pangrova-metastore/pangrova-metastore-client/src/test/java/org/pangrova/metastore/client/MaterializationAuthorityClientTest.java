package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.MaterializationDeclaration;
import org.pangrova.protocol.meta.v1.MaterializationDirectory;
import org.pangrova.protocol.meta.v1.MaterializationHead;
import org.pangrova.protocol.meta.v1.MaterializationSourceTable;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.time.Instant;
import java.util.List;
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

    @Test
    void declarationCannotShadowAPublishedNameOrInventStatusAcrossCuts() throws Exception {
        var published = head();
        var message = MaterializationDeclaration.newBuilder()
                .setCatalog(published.getCatalog()).setCatalogIncarnation(published.getCatalogIncarnation())
                .setCatalogRevision(2).setSchema(published.getSchema()).setName(published.getName())
                .setIncarnation(id(7, 9)).setEpoch(1).setDynamicTable(true).setSuspended(true)
                .setCreatedAt(published.getPublishedAt()).setUpdatedAt(published.getPublishedAt())
                .setCanonicalDefinitionRef(published.getCanonicalPublicationRef())
                .addAllSources(published.getSourcesList()).build();
        var directory = MaterializationDirectory.newBuilder().setPublicationRevision(5)
                .addDeclarations(message).build();
        var rows = MaterializationAuthorityClient.declarations(directory, NOW, List.of());
        assertEquals(1, rows.size());
        assertEquals(new UUID(7, 9), rows.get(0).incarnation());
        assertEquals(new UUID(2, 3), rows.get(0).sources().get(0).tableUuid());
        assertEquals("exact-version", rows.get(0).original().versionId());
        assertThrows(UnsupportedOperationException.class, rows::clear);
        var active = org.pangrova.protocol.meta.v1.MaterializationGeneration.newBuilder()
                .setGenerationId(id(11, 12)).setRevision(4).setPublishedAt(published.getPublishedAt());
        var current = directory.toBuilder().setDeclarations(0, message.toBuilder().setActive(active)).build();
        var generation = MaterializationAuthorityClient.declarations(current, NOW, List.of()).get(0).active();
        assertEquals(new UUID(11, 12), generation.orElseThrow().id());
        assertEquals(4, generation.orElseThrow().revision());
        for (var invalid : List.of(active.clone().setRevision(6), active.clone().clearPublishedAt(),
                active.clone().setGenerationId(message.getIncarnation()), active.clone().clearRevision())) {
            var broken = directory.toBuilder().setDeclarations(0, message.toBuilder().setActive(invalid)).build();
            assertThrows(IllegalArgumentException.class,
                    () -> MaterializationAuthorityClient.declarations(broken, NOW, List.of()));
        }
        var heads = MaterializationAuthorityClient.decode(directory(published), NOW);
        assertThrows(IllegalArgumentException.class,
                () -> MaterializationAuthorityClient.declarations(directory, NOW, heads));
        for (var rejected : List.of(
                directory.toBuilder().setPublicationRevision(0),
                directory.toBuilder().addDeclarations(message.toBuilder().setName("z")),
                directory.toBuilder().setDeclarations(0, message.toBuilder().clearEpoch()),
                directory.toBuilder().setDeclarations(0, message.toBuilder().clearSuspended()),
                directory.toBuilder().setDeclarations(0, message.toBuilder().clearDynamicTable()),
                directory.toBuilder().setDeclarations(0, message.toBuilder().setCatalogRevision(0)),
                directory.toBuilder().setDeclarations(0, message.toBuilder().clearSources()),
                directory.toBuilder().setDeclarations(0, message.toBuilder()
                        .setUpdatedAt(MetaWireCodec.encodeInstant(NOW.plusSeconds(1)))))) {
            assertThrows(IllegalArgumentException.class,
                    () -> MaterializationAuthorityClient.declarations(rejected.build(), NOW, List.of()));
        }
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
