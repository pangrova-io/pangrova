package org.pangrova.protocol.write;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.util.Objects;

/** Connector-supplied, frozen logical Arrow schema for a private original-input task. */
public final class OriginalArrowInputAllocationCodec {
    private OriginalArrowInputAllocationCodec() {}

    /** Uses the original logical SDK schema, including nested and table metadata; sends no row data. */
    public static NativeOriginalArrowInputAllocation freeze(
            NativeWriteAllocation output, Schema logicalSchema,
            long maximumRows, long maximumObjectBytes, long maximumTotalBytes, int maximumObjects) {
        Objects.requireNonNull(output, "output");
        Objects.requireNonNull(logicalSchema, "logicalSchema");
        if (!logicalSchema.getFields().stream().map(Field::getName).toList().equals(output.writeColumnNames())) {
            throw new IllegalArgumentException("Original logical schema differs from allocated ordered columns");
        }
        try {
            var bytes = new ByteArrayOutputStream();
            try (var channel = new WriteChannel(Channels.newChannel(bytes))) {
                MessageSerializer.serialize(channel, logicalSchema);
                ArrowStreamWriter.writeEndOfStream(channel, IpcOption.DEFAULT);
            }
            return new NativeOriginalArrowInputAllocation(output, bytes.toByteArray(),
                    maximumRows, maximumObjectBytes, maximumTotalBytes, maximumObjects);
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot freeze original logical Arrow metadata", impossible);
        }
    }

    /** The Native recipient independently opens this full metadata-only stream and exact digest. */
    public static OriginalArrowInputAllocation encode(NativeOriginalArrowInputAllocation allocation) {
        var output = allocation.output();
        var logical = ByteString.copyFrom(allocation.logicalSchemaIpc());
        return OriginalArrowInputAllocation.newBuilder().setWriteId(output.writeId())
                .setGeneration(output.generation())
                .setDatasetSchemaFenceSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(output.schemaFenceSha256())))
                .addAllWriteColumnNames(output.writeColumnNames())
                .setLogicalSchemaIpc(logical).setLogicalSchemaSha256(ProtocolChecksums.sha256(logical))
                .setMaximumRows(allocation.maximumRows()).setMaximumObjectBytes(allocation.maximumObjectBytes())
                .setMaximumTotalBytes(allocation.maximumTotalBytes())
                .setMaximumObjects(allocation.maximumObjects()).build();
    }
}
