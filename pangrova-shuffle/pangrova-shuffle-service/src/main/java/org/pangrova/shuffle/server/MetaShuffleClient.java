package org.pangrova.shuffle.server;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ApplyShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ReadOriginalShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ShuffleCustodyCut;
import org.pangrova.protocol.meta.v1.ShuffleCustodyObservation;
import org.pangrova.protocol.meta.v1.ShuffleCustodyReceipt;
import org.pangrova.protocol.meta.v1.ShuffleCustodyRoute;
import org.pangrova.protocol.meta.v1.ShuffleCustodyServiceGrpc;
import org.pangrova.protocol.shuffle.codec.ShuffleCustodyIntent;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.shuffle.checksum.ShuffleChecksums;
import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.shuffle.server.ShuffleServiceModel.RegisterCommand;

/** One custody submission. A lost reply permits only a read of the original receipt. */
final class MetaShuffleClient implements AutoCloseable {
    private static final String NAMESPACE = "PANGROVA-META-SHUFFLE-NAMESPACE-V1\0";

    private final ShuffleServiceConfig.Meta config;
    private final ShuffleCustodyRoute route;
    private final ManagedChannel channel;
    private final ShuffleCustodyServiceGrpc.ShuffleCustodyServiceBlockingStub stub;

    MetaShuffleClient(ShuffleServiceConfig config) throws IOException {
        this.config = config.meta();
        route = route(this.config, config.objectStorage());
        var tls = config.security();
        var context = GrpcSslContexts.forClient()
                .trustManager(tls.rootCa().toFile())
                .keyManager(tls.certificateChain().toFile(), tls.privateKey().toFile()).build();
        channel = NettyChannelBuilder.forAddress(this.config.host(), this.config.port())
                .sslContext(context).overrideAuthority(this.config.tlsIdentity())
                .maxInboundMessageSize(32 * 1024).disableRetry().build();
        stub = ShuffleCustodyServiceGrpc.newBlockingStub(channel);
    }

    private static ReadRoute position(ShuffleServiceConfig.Meta meta, boolean custody) {
        return ReadRoute.newBuilder()
                .setGroupId(ByteString.copyFromUtf8(meta.groupId()))
                .setClusterIncarnation(ByteString.copyFromUtf8(meta.clusterIncarnation()))
                .setScopeId(ByteString.copyFromUtf8(custody ? "system/shuffle-custody/v1" : "system/execution-owner/v1"))
                .setOwnerEpoch(custody ? meta.custodyEpoch() : meta.executionEpoch())
                .setDirectoryRevision(custody ? meta.custodyRevision() : meta.executionRevision())
                .setAuthorityEpoch(custody ? meta.custodyAuthorityEpoch() : meta.executionAuthorityEpoch())
                .build();
    }

    static ShuffleCustodyRoute route(ShuffleServiceConfig.Meta meta, ShuffleServiceConfig.ObjectStorage storage) {
        return ShuffleCustodyRoute.newBuilder().setCustody(position(meta, true)).setExecution(position(meta, false))
                .setActorId(meta.actorId()).setProcessIncarnation(meta.processIncarnation())
                .setEnrollmentRevision(meta.enrollmentRevision())
                .setNamespaceSha256(ByteString.copyFrom(ShuffleChecksums.sha256(bytes(out -> {
                    out.writeBytes(NAMESPACE);
                    namespace(out, storage);
                })))).build();
    }

    private static void namespace(DataOutputStream out, ShuffleServiceConfig.ObjectStorage storage) throws IOException {
        text(out, storage.bucket());
        text(out, storage.prefix());
        text(out, storage.region());
        text(out, storage.endpoint() == null ? "" : storage.endpoint().toASCIIString());
    }

    interface Encode {
        void write(DataOutputStream out) throws IOException;
    }

    static byte[] bytes(Encode e) {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            e.write(out);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("invalid shuffle custody record", invalid);
        }
        return buffer.toByteArray();
    }

    static void text(DataOutputStream out, String text) throws IOException {
        ShuffleCustodyIntent.text(out, text);
    }

    static void framed(DataOutputStream out, byte[] data) throws IOException {
        ShuffleCustodyIntent.framed(out, data);
    }

    static byte[] intent(ShuffleCustodyRoute auth, byte[] operation, Encode action) {
        return bytes(out -> {
            ShuffleCustodyIntent.prefix(out, auth, operation);
            action.write(out);
        });
    }

    static void owner(DataOutputStream out, String query, ExecutionOwnerIdentity owner) throws IOException {
        text(out, query);
        text(out, owner.getOwnerId());
        text(out, owner.getOwnerIncarnation());
        out.writeLong(owner.getFencingToken());
    }

    void bind(ShuffleServiceConfig.ObjectStorage storage) {
        apply(out -> {
            out.writeByte(1);
            namespace(out, storage);
        });
    }

    void register(String id, RegisterCommand request) {
        apply(out -> {
            out.writeByte(2);
            text(out, id);
            owner(out, request.queryId(), request.owner());
            out.writeInt(request.stageId());
            out.writeLong(request.planEpoch());
            out.writeInt(request.shape().partitionCount());
            out.writeInt(request.shape().expectedProducerCount());
            out.write(request.shape().producerSetChecksum());
            out.writeLong(request.capabilityExpiresAtMs());
        });
    }

    private ShuffleCustodyRoute authority() {
        var end = Instant.now().plus(config.requestTimeout()).truncatedTo(ChronoUnit.MICROS);
        return route.toBuilder().setAbsoluteDeadline(AnchorInstant.newBuilder()
                .setEpochSecond(end.getEpochSecond()).setNano(end.getNano())).build();
    }

    private ShuffleCustodyServiceGrpc.ShuffleCustodyServiceBlockingStub rpc() {
        return stub.withDeadlineAfter(config.requestTimeout().toNanos(), TimeUnit.NANOSECONDS);
    }

    private static RuntimeException failure(StatusRuntimeException exception) {
        return switch (exception.getStatus().getCode()) {
            case PERMISSION_DENIED, UNAUTHENTICATED -> new SecurityException("shuffle authority denied", exception);
            case RESOURCE_EXHAUSTED -> new IllegalStateException("shuffle authority capacity exhausted", exception);
            case ABORTED -> new IllegalStateException("shuffle metadata conflict or missing original", exception);
            default -> new IllegalStateException("shuffle authority unavailable", exception);
        };
    }

    long apply(Encode action) {
        UUID id = UUID.randomUUID();
        var op = ByteString.copyFrom(ByteBuffer.allocate(16)
                .putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).array());
        var auth = authority();
        byte[] body = intent(auth, op.toByteArray(), action);
        var digest = ByteString.copyFrom(ShuffleChecksums.sha256(body));
        var request = ApplyShuffleCustodyRequest.newBuilder().setCanonicalIntent(ByteString.copyFrom(body))
                .setIntentSha256(digest).build();
        var receipt = submitOnce(op, digest, () -> rpc().applyShuffleCustody(request),
                () -> rpc().readOriginalShuffleCustody(ReadOriginalShuffleCustodyRequest.newBuilder()
                        .setAuthority(authority()).setOperationId(op).setIntentSha256(digest).build()));
        verify(receipt.getCut());
        if (!receipt.getIntentSha256().equals(digest) || !receipt.getOperationId().equals(op)
                || receipt.getCommittedRevision() <= 0
                || receipt.getCommittedRevision() > receipt.getCut().getApplied().getIndex()) {
            throw new IllegalStateException("shuffle receipt does not match the original operation");
        }
        return receipt.getCommittedRevision();
    }

    private static boolean isTransient(StatusRuntimeException error) {
        Status.Code code = error.getStatus().getCode();
        return code == Status.Code.DEADLINE_EXCEEDED || code == Status.Code.UNAVAILABLE
                || code == Status.Code.UNKNOWN || code == Status.Code.CANCELLED;
    }

    static ShuffleCustodyReceipt submitOnce(ByteString operation, ByteString digest,
            Supplier<ShuffleCustodyReceipt> submit, Supplier<ShuffleCustodyReceipt> readOriginal) {
        try {
            return submit.get();
        } catch (StatusRuntimeException submission) {
            if (!isTransient(submission)) throw failure(submission);
            try {
                return readOriginal.get();
            } catch (StatusRuntimeException lookup) {
                // A missing receipt cannot rule out a delayed commit of the first submission.
                var hex = HexFormat.of();
                var pending = new IllegalStateException("shuffle outcome unknown for operation "
                        + hex.formatHex(operation.toByteArray()) + " intent " + hex.formatHex(digest.toByteArray()),
                        submission);
                pending.addSuppressed(lookup);
                throw pending;
            }
        }
    }

    ShuffleCustodyObservation read(ReadShuffleCustodyRequest.Builder request) {
        try {
            var response = rpc().readShuffleCustody(request.setAuthority(authority()).build());
            verify(response.getCut());
            return response;
        } catch (StatusRuntimeException e) {
            throw failure(e);
        }
    }

    private void verify(ShuffleCustodyCut cut) {
        if (!cut.getCustody().equals(route.getCustody()) || !cut.getExecution().equals(route.getExecution())
                || !cut.getNamespaceSha256().equals(route.getNamespaceSha256()) || !cut.hasObservedAt()
                || !cut.getApplied().hasTerm() || !cut.getApplied().hasNodeId() || cut.getApplied().getIndex() <= 0) {
            throw new IllegalStateException("invalid shuffle authority cut");
        }
    }

    @Override
    public void close() {
        channel.shutdownNow();
    }
}
