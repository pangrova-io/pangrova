package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** The shared strict original Meta generated-message boundary. */
@org.pangrova.common.api.annotation.Internal
public final class MetaWireCodec {
    private static final int NANOS_PER_SECOND = 1_000_000_000;

    private MetaWireCodec() {}

    static ReadRoute encodeRoute(MetaRoute route) {
        return ReadRoute.newBuilder()
                .setClusterIncarnation(ByteString.copyFrom(route.clusterIncarnation()))
                .setGroupId(ByteString.copyFrom(route.groupId()))
                .setScopeId(ByteString.copyFrom(route.scopeId()))
                .setOwnerEpoch(route.ownerEpoch())
                .setDirectoryRevision(route.directoryRevision())
                .setAuthorityEpoch(route.authorityEpoch())
                .build();
    }

    static AnchorInstant encodeInstant(Instant instant) {
        return AnchorInstant.newBuilder().setEpochSecond(instant.getEpochSecond()).setNano(instant.getNano()).build();
    }

    static Instant decodeInstant(AnchorInstant value) {
        if (!value.hasEpochSecond() || !value.hasNano()
                || Integer.compareUnsigned(value.getNano(), NANOS_PER_SECOND) >= 0) {
            throw new IllegalArgumentException("Invalid instant");
        }
        return Instant.ofEpochSecond(value.getEpochSecond(), value.getNano());
    }

    static void requireLog(RaftLogId id) {
        if (!id.hasTerm() || !id.hasNodeId() || !id.hasIndex()) {
            throw new IllegalArgumentException("Missing full applied log identity");
        }
    }

    /** Same Raft group only. Equal indices must identify the very same entry. */
    static boolean covers(RaftLogId previous, RaftLogId next) {
        requireLog(previous);
        requireLog(next);
        return previous.equals(next) || later(previous, next);
    }

    static boolean later(RaftLogId previous, RaftLogId next) {
        return advances(previous.getTerm(), previous.getNodeId(), previous.getIndex(),
                next.getTerm(), next.getNodeId(), next.getIndex());
    }

    // PersistedLogId ordering also applies to the already validated Watch projection.
    static boolean advances(long priorTerm, long priorNode, long priorIndex, long term, long node, long index) {
        if (Long.compareUnsigned(index, priorIndex) <= 0) return false;
        int epoch = Long.compareUnsigned(term, priorTerm);
        return epoch > 0 || epoch == 0 && Long.compareUnsigned(node, priorNode) >= 0;
    }

    /** One bounded dispatch. The supplied descriptor enforces the method's response limit. */
    static <Q extends Message, S extends Message> S unary(Channel channel, MethodDescriptor<Q, S> method,
            Q request, int maxRequestBytes, MetaCallDeadline workflow) {
        if (request.getSerializedSize() > maxRequestBytes) {
            throw new IllegalArgumentException("Meta request exceeds method bound");
        }
        var response = ClientCalls.blockingUnaryCall(channel, method,
                CallOptions.DEFAULT.withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS), request);
        workflow.requireLive();
        return response;
    }

    static <T extends Message> T parseCanonical(byte[] wire, Parser<T> parser, int maxBytes) {
        if (wire.length > maxBytes) throw new IllegalArgumentException("Meta response exceeds method bound");
        try {
            T value = parser.parseFrom(wire);
            requireKnown(value);
            if (!Arrays.equals(wire, MetaWireOrder.encode(value))) {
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
            @Override public InputStream stream(Q value) { return new ByteArrayInputStream(MetaWireOrder.encode(value)); }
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

    static <Q extends Message, S extends Message> MethodDescriptor<Q, S> orderedRequest(
            MethodDescriptor<Q, S> method) {
        return method.toBuilder(new MethodDescriptor.Marshaller<Q>() {
            @Override public InputStream stream(Q value) {
                return new ByteArrayInputStream(MetaWireOrder.encode(value));
            }

            @Override public Q parse(InputStream stream) {
                return method.getRequestMarshaller().parse(stream);
            }
        }, method.getResponseMarshaller()).build();
    }

    static <Q extends Message, S extends Message> MethodDescriptor<Q, S> strict(
            MethodDescriptor<Q, S> generated, Parser<S> parser, int maxResponseBytes) {
        return generated.toBuilder(generated.getRequestMarshaller(), new MethodDescriptor.Marshaller<S>() {
            @Override
            public InputStream stream(S value) { return new ByteArrayInputStream(MetaWireOrder.encode(value)); }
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
