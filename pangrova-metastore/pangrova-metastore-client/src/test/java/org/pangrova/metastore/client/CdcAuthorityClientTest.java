package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.CdcAuthorityClient.Command;
import org.pangrova.metastore.client.CdcAuthorityClient.Registration;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceCdcOutcome;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcAuthorityClientTest {
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    private static final UUID KEY = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
    private static final Registration INPUT = new Registration("reader", 4, 64);
    private static final Command REGISTER = Command.register("tenant", "alice", KEY, INPUT);
    private static final SourceCoordinatorActor ACTOR = new SourceCoordinatorActor(
            "0123456789abcdef0123456789abcdef".getBytes(java.nio.charset.StandardCharsets.US_ASCII), 7, "node", "new");
    private static final Instant OBSERVED = Instant.ofEpochSecond(100);

    @Test
    void stableIdUsesOnlyTheOriginalScopedKeyAndHeartbeatKeepsItsTarget() throws Exception {
        assertThat(REGISTER.streamId()).isEqualTo(UUID.fromString("c004b662-b9a7-88a3-a771-73d151054bf5"));
        assertThat(Command.register("other", "alice", KEY, INPUT).streamId()).isNotEqualTo(REGISTER.streamId());
        assertThat(Command.register("tenant", "bob", KEY, INPUT).streamId()).isNotEqualTo(REGISTER.streamId());
        var changed = Command.register("tenant", "alice", KEY, new Registration("reader", 5, 64));
        assertThat(changed.streamId()).isEqualTo(REGISTER.streamId());
        var conflict = new Authority(changed, Mode.CONFLICT);
        assertThat(conflict.call()).isEqualTo(new CdcAuthorityClient.Refused(Reason.CONFLICT));
        assertThat(conflict.writes).isZero();
        var heartbeat = new Authority(new Command("tenant", "alice", KEY, UUID.randomUUID(), Optional.empty()), Mode.FOUND);
        assertThat(heartbeat.call()).isEqualTo(new CdcAuthorityClient.Confirmed(OBSERVED));
        assertThat(heartbeat.writes).isZero();
        assertThat(heartbeat.last.getCdcRequestStatus()).isTrue();
        assertThat(heartbeat.last.getCdcRequestId()).isEqualTo(uuid(KEY));
    }

    @Test
    void onlyConfirmedAbsencePermitsOneMutationAndConflictReadsTheWinningOriginal() throws Exception {
        var racing = new Authority(REGISTER, Mode.RACE);
        assertThat(racing.call()).isEqualTo(new CdcAuthorityClient.Confirmed(OBSERVED));
        assertThat(racing.writes).isOne();
        assertThat(racing.reads).isEqualTo(2);
        assertThat(racing.last.getCdcRequestStatus()).isTrue();
        assertThat(racing.last.getOriginal()).isEqualTo(racing.write);
        for (var mode : new Mode[]{Mode.DENIED, Mode.UNAVAILABLE}) {
            var failure = new Authority(REGISTER, mode);
            assertThat(failure.call()).isEqualTo(mode == Mode.DENIED
                    ? new CdcAuthorityClient.Refused(Reason.PERMISSION_DENIED) : new CdcAuthorityClient.Unknown());
            assertThat(failure.writes).isZero();
        }
        var lost = new Authority(REGISTER, Mode.LOST);
        assertThat(lost.call()).isInstanceOf(CdcAuthorityClient.Unknown.class);
        assertThat(lost.writes).isOne();
        assertThat(lost.last.getCdcRequestStatus()).isFalse();
        assertThat(lost.last.getOriginal()).isEqualTo(lost.write);
    }

    @Test
    void projectionValidatesTheHistoricalDeadlineAndOriginalOutcomeWithoutWeakeningExactChecks() {
        var request = CdcAuthorityClient.original(MetaWireCodec.encodeRoute(ROUTE), REGISTER, ACTOR,
                Instant.ofEpochSecond(400));
        var original = receipt(request, REGISTER);
        assertThat(CdcAuthorityClient.projected(request, REGISTER, original).observedAt()).isEqualTo(OBSERVED);
        assertThatThrownBy(() -> CdcAuthorityClient.checked(request, REGISTER, original))
                .isInstanceOf(StatusRuntimeException.class);
        for (var malformed : new SourceAuthorityMutationReceipt[]{
                original.toBuilder().clearOperationId().build(),
                original.toBuilder().setIntentSha256(ByteString.copyFrom(new byte[32])).build(),
                original.toBuilder().setAppliedRevision(0).build(),
                original.toBuilder().clearOriginalDeadline().build(),
                original.toBuilder().setOriginalDeadline(MetaWireCodec.encodeInstant(OBSERVED)).build(),
                original.toBuilder().setCdc(original.getCdc().toBuilder().setRegistered(false)).build(),
                original.toBuilder().setCdc(original.getCdc().toBuilder().setStreamId(uuid(KEY))).build()}) {
            assertThatThrownBy(() -> CdcAuthorityClient.projected(request, REGISTER, malformed))
                    .isInstanceOf(StatusRuntimeException.class);
        }
    }

    private static ByteString uuid(UUID id) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).array());
    }

    private static SourceAuthorityMutationReceipt receipt(SourceAuthorityMutationRequest request, Command command) {
        var previous = new SourceCoordinatorActor(ACTOR.certificateSha256(), 4, "node", "previous");
        var initial = CdcAuthorityClient.original(request.getRoute(), command, previous, OBSERVED.plusSeconds(1));
        return SourceAuthorityMutationReceipt.newBuilder().setOperationId(initial.getOperationId())
                .setAppliedRevision(11).setOriginalDeadline(initial.getAbsoluteDeadline())
                .setIntentSha256(initial.getIntentSha256()).setCdc(SourceCdcOutcome.newBuilder()
                        .setStreamId(uuid(command.streamId())).setRegistered(command.registration().isPresent())
                        .setObservedAt(MetaWireCodec.encodeInstant(OBSERVED))).build();
    }

    private enum Mode { FOUND, CONFLICT, RACE, DENIED, UNAVAILABLE, LOST }

    private static final class Authority extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        final Command command;
        final Mode mode;
        int reads;
        int writes;
        ResolveSourceAuthorityRequest last;
        SourceAuthorityMutationRequest write;

        Authority(Command command, Mode mode) {
            this.command = command;
            this.mode = mode;
        }

        CdcAuthorityClient.Result call() throws Exception {
            var name = InProcessServerBuilder.generateName();
            var server = InProcessServerBuilder.forName(name).directExecutor().addService(this).build().start();
            var channel = InProcessChannelBuilder.forName(name).directExecutor().disableRetry().build();
            try {
                var client = new CdcAuthorityClient(channel, ROUTE, ByteString.copyFrom(ACTOR.certificateSha256()));
                var end = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5));
                return client.submitRequest(command, ACTOR, end, MetaCallDeadline.start(end, Duration.ofSeconds(5)), () -> {});
            } finally {
                channel.shutdownNow();
                server.shutdownNow();
            }
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> response) {
            reads++;
            last = request;
            var original = request.getOriginal();
            var result = ResolveSourceAuthorityResponse.newBuilder();
            if (mode == Mode.LOST || mode == Mode.RACE && reads == 1) {
                result.setMissing(SourceAuthorityMissing.newBuilder().setOperationId(original.getOperationId())
                        .setIntentSha256(original.getIntentSha256()).setObservedAt(MetaWireCodec.encodeInstant(OBSERVED))
                        .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(10)));
            } else if (mode == Mode.FOUND || mode == Mode.RACE) {
                result.setReceipt(receipt(original, command));
            } else {
                result.setUnavailable(SourceAuthorityUnavailable.newBuilder().setReason(
                        mode == Mode.DENIED ? Reason.PERMISSION_DENIED
                                : mode == Mode.CONFLICT ? Reason.CONFLICT : Reason.UNAVAILABLE));
            }
            response.onNext(result.build());
            response.onCompleted();
        }

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> response) {
            writes++;
            write = request;
            if (mode == Mode.LOST) {
                response.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            response.onNext(SourceAuthorityMutationResponse.newBuilder()
                    .setUnavailable(SourceAuthorityUnavailable.newBuilder().setReason(Reason.CONFLICT)).build());
            response.onCompleted();
        }
    }
}
