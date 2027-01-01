package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef;
import org.pangrova.protocol.catalog.RemoteShuffleAdmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ShuffleNativeEvidenceTest {
    private static final ByteString SOURCE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final byte[] HEAD = HexFormat.of().parseHex("34".repeat(32));

    private record Input(UUID id, String table, long snapshot, long revision, ByteString membership) {
        private byte[] digest() {
            var hash = Sha256Digests.sha256();
            hash.update("PANGROVA-META-NATIVE-FORMAT-MEMBERSHIP-V1\0".getBytes(StandardCharsets.US_ASCII));
            return hash.digest(membership.toByteArray());
        }

        private byte[] original() {
            String key = table + "/metadata/version.json";
            var object = new ImmutableRootRef.ObjectRef(
                    new ExactObjectRevision(StorageType.S3, "44".repeat(32), key, "v1", 256), "ab".repeat(32));
            var ref = SourceCatalogIntentCodec.encode(out -> ImmutableRootRefCodec.writeObject(out, object));
            return SourceCatalogIntentCodec.encode(out -> {
                out.writeBytes("MNI1");
                out.writeLong(id.getMostSignificantBits());
                out.writeLong(id.getLeastSignificantBits());
                out.writeUTF("s3://warehouse/" + table);
                out.writeUTF("s3://warehouse/" + key);
                out.writeShort(ref.length);
                out.write(ref);
                out.write(HEAD);
                out.writeLong(snapshot);
                out.write(digest());
                out.writeShort(membership.size());
                membership.writeTo(out);
                out.writeShort(1);
                out.writeInt(1);
                out.writeUTF("id");
            });
        }

        void write(DataOutputStream out) throws IOException {
            out.writeLong(snapshot);
            out.writeLong(revision);
            out.writeLong(7);
            out.writeLong(id.getMostSignificantBits());
            out.writeLong(id.getLeastSignificantBits());
            out.writeLong(2);
            out.write(HEAD);
            out.write(digest());
            for (var name : List.of("lake", "inc", "db", table)) text(out, name);
        }
    }

    private final Input left = new Input(new UUID(1, 2), "orders", 3, 7,
            IcebergInputReaderTest.nativeProof(SOURCE, "56".repeat(32)));
    private final Input right = new Input(new UUID(Long.MIN_VALUE, 3), "prices", 8, 7,
            IcebergInputReaderTest.nativeProof(SOURCE, "57".repeat(32)));

    @Test
    void checksEveryOriginalInUnsignedIdOrderAndRejectsDetachedEvidence() throws IOException {
        var signed = selection(left, right);
        var both = originals(left, right);
        assertEquals(right.id, RemoteShuffleAdmission.nativeSources(signed).inputs().get(1).uuid());
        ShuffleNativeEvidence.require(signed, "worker", both);
        assertThrows(IOException.class, () -> ShuffleNativeEvidence.require(signed, "other", both));
        assertThrows(IOException.class, () -> ShuffleNativeEvidence.require(signed, "worker", originals(left, left)));
        assertThrows(IOException.class, () -> ShuffleNativeEvidence.require(signed, "worker", originals(right, left)));
        var replaced = new Input(right.id, right.table, right.snapshot + 1, right.revision, right.membership);
        assertThrows(IOException.class, () -> ShuffleNativeEvidence.require(signed, "worker", originals(left, replaced)));
        assertThrows(IOException.class, () -> ShuffleNativeEvidence.require(signed, "worker", originals(left)));
        assertThrows(IOException.class, () -> ShuffleNativeEvidence.require(signed, "worker", both.substring(0, both.size() - 1)));
        assertThrows(IOException.class, () -> ShuffleNativeEvidence.require(signed, "worker", both.concat(both)));
        assertThrows(IOException.class, () -> ShuffleNativeEvidence.require(signed, "worker", ByteString.copyFrom(left.original())));
    }

    @Test
    void rejectsUnorderedDuplicatedOrCrossRevisionSources() {
        assertThrows(IllegalArgumentException.class, () -> RemoteShuffleAdmission.nativeSources(selection(right, left)));
        assertThrows(IllegalArgumentException.class, () -> RemoteShuffleAdmission.nativeSources(selection(left, left)));
        var stale = new Input(right.id, right.table, right.snapshot, 6, right.membership);
        assertThrows(IllegalArgumentException.class, () -> RemoteShuffleAdmission.nativeSources(selection(left, stale)));
        var reused = new Input(right.id, right.table, right.snapshot, right.revision, left.membership);
        assertThrows(IllegalArgumentException.class, () -> RemoteShuffleAdmission.nativeSources(selection(left, reused)));
    }

    private static ByteString originals(Input... sources) {
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            out.writeBytes("PSM1");
            out.writeByte(sources.length);
            for (var input : sources) {
                var frame = input.original();
                out.writeInt(frame.length);
                out.write(frame);
            }
        }));
    }

    // Only the selection and evidence codecs are exercised here. The live authority verifies the signature.
    private static ByteString selection(Input first, Input second) {
        return ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            SubmitTaskRequest.REMOTE_SHUFFLE_PREFIX.writeTo(out);
            out.writeInt(3);
            out.writeInt(0);
            out.write(HEAD);
            out.writeShort(8080);
            out.writeByte(5);
            out.write(HEAD);
            out.writeByte(2);
            first.write(out);
            second.write(out);
            text(out, "tenant");
            text(out, "alice");
            out.write(HEAD);
            text(out, "worker");
            out.writeLong(8);
            out.writeLong(9);
            out.writeByte(1);
        }));
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        var bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }
}
