package org.pangrova.protocol.arrow;

import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Schema;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.Channels;
import java.util.Objects;

/** Interchange boundary for a single, bounded Arrow IPC Schema message followed by EOS. */
public final class SchemaOnlyIpc {
    private SchemaOnlyIpc() {}

    /** Read exactly one schema message and EOS without allocating any record batch. */
    public static Schema open(byte[] bytes, int maximumBytes) {
        Objects.requireNonNull(bytes, "bytes");
        int prefix = 2 * Integer.BYTES;
        if (bytes.length <= 2 * prefix || bytes.length > maximumBytes) {
            throw new IllegalArgumentException("Expected a bounded complete metadata stream");
        }
        var frame = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        if (frame.getInt(0) != MessageSerializer.IPC_CONTINUATION_TOKEN
                || frame.getInt(4) != bytes.length - 2 * prefix
                || frame.getInt(bytes.length - prefix) != MessageSerializer.IPC_CONTINUATION_TOKEN
                || frame.getInt(bytes.length - Integer.BYTES) != 0) {
            throw new IllegalArgumentException("Expected a single Arrow schema metadata stream with EOS");
        }
        try (var channel = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(bytes)))) {
            var schema = MessageSerializer.deserializeSchema(channel);
            if (channel.bytesRead() != bytes.length - prefix || schema == null || schema.getFields().isEmpty()) {
                throw new IllegalArgumentException("Expected only nonempty Arrow schema metadata");
            }
            return schema;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid Arrow schema metadata", malformed);
        }
    }
}
