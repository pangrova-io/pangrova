package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Rust command::framed lengths are unsigned u16. The interval frame32 is a separate contract. */
class MaterializationInputCodecTest {
    private static final String ROOT = "s3://warehouse/private";
    private static final String KEY = "private/metadata/v1.json";

    @Test
    void declarationDecodesUnsignedFramesAndExactVersion() throws IOException {
        var bytes = new ByteArrayOutputStream();
        var out = new DataOutputStream(bytes);
        out.writeBytes("MES1");
        out.writeLong(1);
        out.writeLong(2);
        out.writeUTF(ROOT);
        out.writeUTF("s3://warehouse/" + KEY);
        var object = new ByteArrayOutputStream();
        var ref = new DataOutputStream(object);
        ref.writeByte(1);
        ref.write(digest(1));
        ref.writeUTF(KEY);
        ref.writeUTF("original");
        ref.writeLong(17);
        ref.write(digest(2));
        out.writeShort(object.size());
        object.writeTo(out);
        out.write(digest(3));
        out.write(digest(4));
        out.writeShort(1);
        out.writeInt(7);
        out.writeUTF("id");
        var wire = ByteString.copyFrom(bytes.toByteArray());
        var original = MaterializationEmptyEvidence.decode(wire);
        assertThat(original.uuid()).isEqualTo(new UUID(1, 2));
        assertThat(original.fields()).isEqualTo(Map.of(7, "id"));
        assertThat(original.metadata().revision().versionId()).isEqualTo("original");
        assertThat(original.metadata().uri()).isEqualTo("s3://warehouse/" + KEY);
        assertThatThrownBy(() -> MaterializationEmptyEvidence.decode(wire.substring(0, wire.size() - 1)))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> MaterializationNativeInputEvidence.decode(wire)).isInstanceOf(IOException.class);
    }

    @Test
    void dependencyRequiresPinAndExactRootAndRejectsCrossPurposeOrTruncation() throws IOException {
        var bytes = new ByteArrayOutputStream();
        var out = new DataOutputStream(bytes);
        out.writeBytes("MDI1");
        out.writeUTF("original");
        out.writeUTF("pin");
        out.writeLong(8);
        out.writeLong(7);
        out.write(digest(1));
        out.write(digest(2));
        out.writeShort(32768);
        out.write(new byte[32768]);
        var missing = ByteString.copyFrom(bytes.toByteArray());
        out.writeUTF(ROOT);
        var wire = ByteString.copyFrom(bytes.toByteArray());
        var envelope = MaterializationDependencyEvidence.decode(wire);
        assertThat(envelope.root()).isEqualTo(ROOT);
        assertThat(envelope.membership().size()).isEqualTo(32768);
        assertThat(envelope.fieldsSha256()).isEqualTo(ByteString.copyFrom(digest(1)));
        assertThatThrownBy(() -> MaterializationDependencyEvidence.decode(missing)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> MaterializationDependencyEvidence.decode(wire.concat(ByteString.copyFromUtf8("extra"))))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> MaterializationEmptyEvidence.decode(wire)).isInstanceOf(IOException.class);
    }

    @Test
    void noSnapshotAndNoPhysicalFilesAreDistinctMetaWindowCommitments() {
        var uuid = new UUID(0x0101010101010101L, 0x0101010101010101L);
        String proof = "03".repeat(32);
        var empty = new IcebergInputReader.Snapshot(1, -1, "02".repeat(32), java.util.Optional.empty(),
                false, java.util.Optional.of(proof));
        var source = ReadTaskWindow.Source.fullSource(true, uuid, empty, proof);
        assertThat(java.util.HexFormat.of().formatHex(source.toByteArray()))
                .isEqualTo("f16461f041b8551ab3f01b86f3f611a73868896f8eca204b6c1873649902ec0c");
        assertThatThrownBy(() -> ReadTaskWindow.Source.fullSource(false, uuid, empty, proof))
                .isInstanceOf(RuntimeException.class);
        var writer = ReadTaskWindow.Source.dependencyBinding(true, "01".repeat(32), "02".repeat(32), proof, 8, 7);
        assertThat(java.util.HexFormat.of().formatHex(writer.toByteArray()))
                .isEqualTo("e64e57a74f23469874240dbf615ce33474a58ab382ca26bae8cc34ab70c2ccb3");
        assertThat(ReadTaskWindow.Source.dependencyBinding(false, "01".repeat(32), "02".repeat(32), proof, 8, 7))
                .isNotEqualTo(writer);
    }

    private static byte[] digest(int repeated) {
        byte[] bytes = new byte[32];
        Arrays.fill(bytes, (byte) repeated);
        return bytes;
    }
}
