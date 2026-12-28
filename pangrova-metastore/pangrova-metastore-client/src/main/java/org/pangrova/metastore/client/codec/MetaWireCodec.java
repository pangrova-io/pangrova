package org.pangrova.metastore.client.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.List;

/** Conversion and bounded standard-protobuf parsing for generated Meta messages. */
@org.pangrova.common.api.annotation.Internal
public final class MetaWireCodec {
    public static final int MAX_CHANNEL_MESSAGE_BYTES = 8 * 1024 * 1024;
    private static final int NANOS_PER_SECOND = 1_000_000_000;

    private MetaWireCodec() {}

    /** Detach a retained original from caller-owned buffers, including unsafe protobuf views. */
    public static ByteString snapshot(ByteString value) {
        if (value.size() > MAX_CHANNEL_MESSAGE_BYTES) {
            throw new IllegalArgumentException("Meta bytes exceed the channel limit");
        }
        return ByteString.copyFrom(value.asReadOnlyByteBuffer());
    }

    /** A builder copy shares nested ByteStrings. Freeze the entire message once on entry. */
    public static <T extends Message> T snapshot(T value, Parser<T> parser) {
        int size = value.getSerializedSize();
        if (size < 0 || size > MAX_CHANNEL_MESSAGE_BYTES) {
            throw new IllegalArgumentException("Meta message exceeds the channel limit");
        }
        // Repeated values can overflow protobuf's int size even when individual values are small.
        byte[] bytes = new byte[size];
        var output = CodedOutputStream.newInstance(bytes);
        try {
            value.writeTo(output);
        } catch (IOException failure) {
            throw new IllegalArgumentException("Meta message exceeds its encoded size", failure);
        }
        if (output.spaceLeft() != 0) {
            throw new IllegalArgumentException("Incomplete Meta snapshot");
        }
        T copy = parseBounded(bytes, parser, MAX_CHANNEL_MESSAGE_BYTES);
        // Reject lossy UTF-16 replacement or an unknown field that would overwrite a known field.
        if (!copy.equals(value)) {
            throw new IllegalArgumentException("Meta message changed while taking its snapshot");
        }
        return copy;
    }

    /** Restore a complete directory identity, rejecting missing fields or unknown wire extensions. */
    public static MetaRoute decodeRoute(ReadRoute route) {
        requireKnown(route);
        var result = new MetaRoute(route.getClusterIncarnation().toByteArray(), route.getGroupId().toByteArray(),
                route.getScopeId().toByteArray(), route.getOwnerEpoch(), route.getDirectoryRevision(),
                route.getAuthorityEpoch());
        if (!encodeRoute(result).equals(route)) throw new IllegalArgumentException("Incomplete Meta directory route");
        return result;
    }

    /** Copies the selected cluster, group, scope and authority versions into a read route. */
    public static ReadRoute encodeRoute(MetaRoute route) {
        return ReadRoute.newBuilder()
                .setClusterIncarnation(ByteString.copyFrom(route.clusterIncarnation()))
                .setGroupId(ByteString.copyFrom(route.groupId()))
                .setScopeId(ByteString.copyFrom(route.scopeId()))
                .setOwnerEpoch(route.ownerEpoch())
                .setDirectoryRevision(route.directoryRevision())
                .setAuthorityEpoch(route.authorityEpoch())
                .build();
    }

    public static AnchorInstant encodeInstant(Instant instant) {
        return AnchorInstant.newBuilder().setEpochSecond(instant.getEpochSecond()).setNano(instant.getNano()).build();
    }

    /** Rejects missing time components and nanoseconds outside the current second. */
    public static Instant decodeInstant(AnchorInstant value) {
        if (!value.hasEpochSecond() || !value.hasNano()
                || Integer.compareUnsigned(value.getNano(), NANOS_PER_SECOND) >= 0) {
            throw new IllegalArgumentException("Invalid instant");
        }
        return Instant.ofEpochSecond(value.getEpochSecond(), value.getNano());
    }

    public static void requireLog(RaftLogId id) {
        if (!id.hasTerm() || !id.hasNodeId() || !id.hasIndex()) {
            throw new IllegalArgumentException("Missing full applied log identity");
        }
    }

    /** Same Raft group only. Equal indices must identify the very same entry. */
    public static boolean covers(RaftLogId previous, RaftLogId next) {
        requireLog(previous);
        requireLog(next);
        return previous.equals(next) || later(previous, next);
    }

    public static boolean later(RaftLogId previous, RaftLogId next) {
        return advances(previous.getTerm(), previous.getNodeId(), previous.getIndex(),
                next.getTerm(), next.getNodeId(), next.getIndex());
    }

    // PersistedLogId ordering also applies to the already validated Watch projection.
    public static boolean advances(long priorTerm, long priorNode, long priorIndex, long term, long node, long index) {
        if (Long.compareUnsigned(index, priorIndex) <= 0) return false;
        int epoch = Long.compareUnsigned(term, priorTerm);
        return epoch > 0 || epoch == 0 && Long.compareUnsigned(node, priorNode) >= 0;
    }

    /**
     * Parses a bounded protobuf frame with standard protobuf semantics.
     * Unknown fields and arbitrary field order are accepted; only malformed or oversized frames are rejected.
     */
    public static <T extends Message> T parseBounded(byte[] wire, Parser<T> parser, int maxBytes) {
        if (wire.length > maxBytes) throw new IllegalArgumentException("Meta response exceeds method bound");
        try {
            return parser.parseFrom(wire);
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Malformed Meta response", failure);
        }
    }

    /** Rejects unknown fields at any depth; callers use this only at application-level canonical encoders. */
    public static void requireKnown(Message message) {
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

    /** Standard bounded protobuf request decoding for a private server's incoming frame. */
    public static <Q extends Message, S extends Message> MethodDescriptor<Q, S> boundedRequest(
            MethodDescriptor<Q, S> generated, Parser<Q> parser, int maxRequestBytes) {
        return generated.toBuilder(new MethodDescriptor.Marshaller<Q>() {
            @Override public InputStream stream(Q value) { return new ByteArrayInputStream(value.toByteArray()); }
            @Override public Q parse(InputStream stream) {
                try {
                    return parseBounded(stream.readNBytes(maxRequestBytes + 1), parser, maxRequestBytes);
                } catch (IOException | IllegalArgumentException failure) {
                    throw Status.INVALID_ARGUMENT.withDescription("Invalid Meta request").withCause(failure)
                            .asRuntimeException();
                }
            }
        }, generated.getResponseMarshaller()).build();
    }

    /** Decodes bounded protobuf responses and reports malformed frames as DATA_LOSS. */
    public static <Q extends Message, S extends Message> MethodDescriptor<Q, S> boundedResponse(
            MethodDescriptor<Q, S> generated, Parser<S> parser, int maxResponseBytes) {
        return generated.toBuilder(generated.getRequestMarshaller(), new MethodDescriptor.Marshaller<S>() {
            @Override
            public InputStream stream(S value) { return new ByteArrayInputStream(value.toByteArray()); }
            @Override
            public S parse(InputStream stream) {
                try {
                    return parseBounded(stream.readNBytes(maxResponseBytes + 1), parser, maxResponseBytes);
                } catch (IOException | IllegalArgumentException failure) {
                    throw Status.DATA_LOSS.withDescription("Invalid Meta response").withCause(failure)
                            .asRuntimeException();
                }
            }
        }).build();
    }
}
