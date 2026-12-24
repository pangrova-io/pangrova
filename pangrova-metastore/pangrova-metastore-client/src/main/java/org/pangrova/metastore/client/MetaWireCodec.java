package org.pangrova.metastore.client;

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import io.grpc.MethodDescriptor;
import io.grpc.Status;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.List;

/** The shared strict original Meta generated-message boundary. */
@org.pangrova.common.api.annotation.Internal
public final class MetaWireCodec {
    private MetaWireCodec() {}

    static <T extends Message> T parseCanonical(byte[] wire, Parser<T> parser, int maxBytes) {
        if (wire.length > maxBytes) throw new IllegalArgumentException("Meta response exceeds method bound");
        try {
            T value = parser.parseFrom(wire);
            requireKnown(value);
            if (!Arrays.equals(wire, value.toByteArray())) {
                throw new IllegalArgumentException("Noncanonical Meta response");
            }
            return value;
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Malformed Meta response", failure);
        }
    }

    static void requireKnown(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Unknown Meta message fields");
        }
        for (var entry : message.getAllFields().entrySet()) {
            if (entry.getKey().getJavaType() != FieldDescriptor.JavaType.MESSAGE) continue;
            if (entry.getKey().isRepeated()) {
                for (Object value : (List<?>) entry.getValue()) requireKnown((Message) value);
            } else {
                requireKnown((Message) entry.getValue());
            }
        }
    }

    /** The same generated canonical decoder for a private server's bounded incoming frame. */
    public static <Q extends Message, S extends Message> MethodDescriptor<Q, S> strictIncoming(
            MethodDescriptor<Q, S> generated, Parser<Q> parser, int maxRequestBytes) {
        return generated.toBuilder(new MethodDescriptor.Marshaller<Q>() {
            @Override public InputStream stream(Q value) { return new ByteArrayInputStream(value.toByteArray()); }
            @Override public Q parse(InputStream stream) {
                try {
                    return parseCanonical(stream.readNBytes(maxRequestBytes + 1), parser, maxRequestBytes);
                } catch (IOException | IllegalArgumentException failure) {
                    throw Status.INVALID_ARGUMENT.withDescription("Invalid canonical Meta request").withCause(failure)
                            .asRuntimeException();
                }
            }
        }, generated.getResponseMarshaller()).build();
    }

    static <Q extends Message, S extends Message> MethodDescriptor<Q, S> strict(
            MethodDescriptor<Q, S> generated, Parser<S> parser, int maxResponseBytes) {
        return generated.toBuilder(generated.getRequestMarshaller(), new MethodDescriptor.Marshaller<S>() {
            @Override
            public InputStream stream(S value) { return new ByteArrayInputStream(value.toByteArray()); }
            @Override
            public S parse(InputStream stream) {
                try {
                    return parseCanonical(stream.readNBytes(maxResponseBytes + 1), parser, maxResponseBytes);
                } catch (IOException | IllegalArgumentException failure) {
                    throw Status.DATA_LOSS.withDescription("Invalid canonical Meta response").withCause(failure)
                            .asRuntimeException();
                }
            }
        }).build();
    }
}
