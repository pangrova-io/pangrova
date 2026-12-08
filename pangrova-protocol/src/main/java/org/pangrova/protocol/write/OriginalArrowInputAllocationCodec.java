package org.pangrova.protocol.write;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.util.Objects;
import java.util.Arrays;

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

    /** Decode only the complete metadata stream observed at the original Native schema boundary. */
    public static Schema openSchema(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        byte[] eos = {(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0, 0, 0, 0};
        if (bytes.length <= eos.length || bytes.length > 16 * 1024 * 1024
                || !Arrays.equals(bytes, bytes.length - eos.length, bytes.length, eos, 0, eos.length)) {
            throw new IllegalArgumentException("Original Arrow allocation requires a complete metadata stream");
        }
        try (var channel = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(bytes)))) {
            var schema = MessageSerializer.deserializeSchema(channel);
            if (channel.bytesRead() != bytes.length - eos.length || schema.getFields().isEmpty()) {
                throw new IllegalArgumentException("Original Arrow allocation contains other than schema metadata");
            }
            return schema;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid original Arrow schema metadata", malformed);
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
