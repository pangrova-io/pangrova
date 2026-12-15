package org.pangrova.protocol.write;

import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;

import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;

import java.io.ByteArrayInputStream;
import java.nio.channels.Channels;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class OriginalArrowInputAllocationCodecTest {
    @Test
    void retainsOriginalConnectorSchemaAndIndependentDatasetFence() throws Exception {
        var original = new NativeWriteAllocation("s3://warehouse/table", NativeWriteOperation.CREATE, 0,
                new byte[32], "write", "_pangrova/write-staging/write", "generation",
                List.of("id", "payload"));
        var logical = new Schema(List.of(
                new Field("id", FieldType.notNullable(new ArrowType.Int(64, true)), List.of()),
                new Field("payload", new FieldType(true, new ArrowType.Struct(), null,
                        Map.of("ARROW:extension:name", "lance.blob.v2")), List.of(
                        new Field("data", FieldType.nullable(new ArrowType.LargeBinary()), List.of()),
                        new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of())))),
                Map.of("lance.blob.managed", "true"));
        var allocated = OriginalArrowInputAllocationCodec.freeze(original, logical, 94, 8192, 16384, 8);
        var binding = OriginalArrowInputAllocation.parseFrom(
                OriginalArrowInputAllocationCodec.encode(allocated).toByteArray());
        assertThat(binding.getWriteId()).isEqualTo(original.writeId());
        assertThat(binding.getGeneration()).isEqualTo(original.generation());
        assertThat(binding.getDatasetSchemaFenceSha256().getDigest().toByteArray())
                .isEqualTo(original.schemaFenceSha256());
        assertThat(binding.getLogicalSchemaSha256()).isEqualTo(ProtocolChecksums.sha256(binding.getLogicalSchemaIpc()));
        assertThat(binding.getMaximumRows()).isEqualTo(94);
        var schemaBytes = binding.getLogicalSchemaIpc().toByteArray();
        try (var channel = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(schemaBytes)))) {
            assertThat(MessageSerializer.deserializeSchema(channel)).isEqualTo(logical);
            // No row payload: the only bytes after the schema are the standard stream EOS.
            assertThat(channel.bytesRead()).isEqualTo(schemaBytes.length - 8L);
        }
        var copied = allocated.logicalSchemaIpc();
        copied[0] = 0;
        assertThat(OriginalArrowInputAllocationCodec.encode(allocated)).isEqualTo(binding);
    }
}
