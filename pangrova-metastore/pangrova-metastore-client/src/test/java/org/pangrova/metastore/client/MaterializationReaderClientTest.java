package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Scope;
import org.pangrova.metastore.client.MaterializationReaderClient.Pinned;
import org.pangrova.metastore.client.MaterializationReaderClient.Request;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MaterializationReaderClientTest {
    private static final Request REQUEST = request(9);
    private static final String ROOT = "s3://fixture/warehouse";
    private static final String METADATA = ROOT + "/metadata/v1.json";
    private static final java.util.Optional<MaterializationReaderClient.ProtectedLocation> LOCATION =
            java.util.Optional.of(new MaterializationReaderClient.ProtectedLocation(ROOT, METADATA));

    @Test
    void originalOwnerCanonicalBytesAgreeWithRustAndCannotSwitchTheAdmissionCut() {
        assertEquals("dab9431c4a199656cc4f1ce697867d73d3ded93a33903d105098fb6a66ca6ceb",
                HexFormat.of().formatHex(REQUEST.digest()));
        assertEquals("5360fbfbe345540dc0070cf5b4f099ce3e2b1dc1b43e5a12c92973c620888450",
                HexFormat.of().formatHex(REQUEST.operationId()));
        var changed = request(10);
        assertEquals(HexFormat.of().formatHex(REQUEST.operationId()), HexFormat.of().formatHex(changed.operationId()));
        assertNotEquals(HexFormat.of().formatHex(REQUEST.digest()), HexFormat.of().formatHex(changed.digest()));
    }

    @Test
    void canonicalReaderProofContainsThePhysicalGenerationAndExactImmutableMetadataVersion() throws IOException {
        byte[] bytes = proof(8, "__pangrova_mat_" + "1".repeat(32));
        var observed = MaterializationReaderClient.decode(REQUEST, 10, bytes,
                Instant.ofEpochSecond(5), Instant.ofEpochSecond(10), LOCATION);
        assertEquals(10, observed.pinRevision());
        assertEquals(Instant.ofEpochSecond(20), observed.pinExpiresAt());
        assertEquals(REQUEST, observed.request());
        var generation = (Pinned) observed.selection();
        assertEquals(new UUID(0, 2), generation.generation());
        assertEquals(77, generation.nativeSnapshot());
        assertEquals("version-1", generation.metadata().revision().versionId());
        assertEquals("06".repeat(32), generation.metadata().contentSha256());
        assertTrue(generation.physicalTable().startsWith("__pangrova_mat_"));
    }

    @Test
    void otherOriginalRequestFutureGenerationTrailingBytesAndNonCanonicalCandidateAreDenied() throws IOException {
        byte[] bytes = proof(8, "__pangrova_mat_" + "1".repeat(32));
        assertThrows(io.grpc.StatusRuntimeException.class, () -> MaterializationReaderClient.decode(
                request(10), 11, bytes, Instant.ofEpochSecond(5), Instant.ofEpochSecond(10), LOCATION));
        assertThrows(io.grpc.StatusRuntimeException.class, () -> MaterializationReaderClient.decode(
                REQUEST, 10, proof(11, "__pangrova_mat_" + "1".repeat(32)),
                Instant.ofEpochSecond(5), Instant.ofEpochSecond(10), LOCATION));
        assertThrows(io.grpc.StatusRuntimeException.class, () -> MaterializationReaderClient.decode(
                REQUEST, 10, proof(8, "__pg_dt_" + "1".repeat(32)),
                Instant.ofEpochSecond(5), Instant.ofEpochSecond(10), LOCATION));
        assertThrows(io.grpc.StatusRuntimeException.class, () -> MaterializationReaderClient.decode(
                REQUEST, 10, java.util.Arrays.copyOf(bytes, bytes.length + 1),
                Instant.ofEpochSecond(5), Instant.ofEpochSecond(10), LOCATION));
    }

    private static Request request(long publicationRevision) {
        return new Request(new DdlOwner(new ExecutionAnchor("reader", "coord", "inc", 7,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(30)), "01".repeat(32), 4),
                "02".repeat(32), new Scope("tenant", "alice", 5, publicationRevision),
                new Name("lake", "sales", "rollup"));
    }

    private static byte[] proof(long generationRevision, String physical) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.write(REQUEST.body());
            out.writeLong(3);
            out.writeInt(0);
            out.writeLong(20);
            out.writeInt(0);
            out.writeByte(3);
            for (int id = 1; id <= 3; id++) {
                out.writeLong(0);
                out.writeLong(id);
            }
            out.writeLong(generationRevision);
            out.writeLong(3);
            out.writeLong(8);
            out.writeLong(77);
            SourceCatalogIntentCodec.text(out, "lake-inc", 256);
            SourceCatalogIntentCodec.text(out, physical, 256);
            out.write(HexFormat.of().parseHex("03".repeat(32)));
            out.write(HexFormat.of().parseHex("04".repeat(32)));
            out.write(HexFormat.of().parseHex(org.pangrova.common.crypto.Sha256Digests.sha256Hex(METADATA)));
            out.writeByte(1);
            out.write(HexFormat.of().parseHex("05".repeat(32)));
            SourceCatalogIntentCodec.text(out, "warehouse/metadata/v1.json", 4096);
            SourceCatalogIntentCodec.text(out, "version-1", 4096);
            out.writeLong(11);
            out.write(HexFormat.of().parseHex("06".repeat(32)));
        }
        return bytes.toByteArray();
    }
}
