package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationRequest;
import org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RealtimeEventPublicationObservation;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Transport-level evidence matching. The signed Worker response is opaque at this boundary. */
class RealtimeEventMergeRecoveryTest {
    private static final ByteString OBSERVED = ByteString.copyFromUtf8("original-observe-result");
    private static final ReadRealtimeEventPublicationRequest REQUEST = ReadRealtimeEventPublicationRequest.newBuilder()
            .setTenant("tenant").setPrincipal("operator").setCatalog("events").setSchema("default")
            .setTable("data").setTableId("physical-id").setOriginalEventStep(OBSERVED).build();

    @Test
    void lostObservationReceiptAndLostResolutionUseOneExactReadAndNoSecondWrite() throws Exception {
        var service = new Journal(OBSERVED);
        var recovered = service.complete(false);
        assertThat(recovered.getCurrentEventStep()).isEqualTo(OBSERVED);
        assertThat(service.writes).isOne();
        assertThat(service.resolution.getOriginal()).isEqualTo(service.write);
        assertThat(service.reads).isOne();
        assertThat(service.read.getOriginalEventStep()).isEqualTo(
                service.write.getEventPublication().getCanonicalOriginalBody());
        assertThat(service.read.getAbsoluteDeadline()).isEqualTo(service.write.getAbsoluteDeadline());
    }

    @Test
    void priorIssuanceOrOtherWorkerResultNeverConfirmsAnObservation() {
        for (var evidence : new ByteString[]{ByteString.EMPTY, OBSERVED.concat(ByteString.copyFromUtf8("other"))}) {
            var service = new Journal(evidence);
            assertThatThrownBy(() -> service.complete(false)).isInstanceOf(StatusRuntimeException.class);
            assertThat(service.writes).isOne();
            assertThat(service.reads).isOne();
        }
    }

    @Test
    void explicitDenialDoesNotAttemptToRecoverThroughTheObservationReader() {
        var service = new Journal(OBSERVED);
        service.denied = true;
        assertThatThrownBy(() -> service.complete(false)).isInstanceOf(IllegalStateException.class);
        assertThat(service.writes).isOne();
        assertThat(service.resolution).isNull();
        assertThat(service.reads).isZero();
    }

    @Test
    void adoptionCannotBeInferredFromAReceiptWithoutThePublishedData() {
        var service = new Journal(OBSERVED);
        assertThatThrownBy(() -> service.complete(true)).isInstanceOf(StatusRuntimeException.class);
        assertThat(service.writes).isOne();
        assertThat(service.reads).isOne();
    }

    private static final class Journal extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        private final ByteString retained;
        private int writes;
        private int reads;
        private boolean denied;
        private SourceAuthorityMutationRequest write;
        private ResolveSourceAuthorityRequest resolution;
        private ReadRealtimeEventPublicationRequest read;

        private Journal(ByteString retained) {
            this.retained = retained;
        }

        RealtimeEventPublicationObservation complete(boolean requireHead) throws Exception {
            String name = InProcessServerBuilder.generateName();
            var server = InProcessServerBuilder.forName(name).directExecutor().addService(this).build().start();
            var channel = InProcessChannelBuilder.forName(name).directExecutor().disableRetry().build();
            try {
                var route = ReadRoute.newBuilder().setDirectoryRevision(1).build();
                var merges = new RealtimeEventPublicationClient(channel, route).merges();
                var actor = new SourceCoordinatorActor(OBSERVED.concat(OBSERVED).substring(0, 32).toByteArray(),
                        1, "coordinator", "process");
                var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5));
                var call = new RealtimeEventPostingClient.Call(actor, deadline,
                        MetaCallDeadline.start(deadline, Duration.ofSeconds(5)));
                return merges.complete(call, REQUEST, requireHead).orElseThrow();
            } finally {
                channel.shutdownNow();
                server.shutdownNow();
            }
        }

        @Override
        public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> response) {
            write = request;
            writes++;
            if (denied) {
                response.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder().setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED))
                        .build());
                response.onCompleted();
            } else {
                response.onError(Status.UNAVAILABLE.asRuntimeException());
            }
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> response) {
            resolution = request;
            response.onError(Status.UNAVAILABLE.asRuntimeException());
        }

        @Override
        public void readRealtimeEventPublication(ReadRealtimeEventPublicationRequest request,
                StreamObserver<ReadRealtimeEventPublicationResponse> response) {
            read = request;
            reads++;
            var now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
            var observation = RealtimeEventPublicationObservation.newBuilder().setSelection(request)
                    .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(5))
                    .setObservedAt(MetaWireCodec.encodeInstant(now)).setObservationExpiresAt(request.getAbsoluteDeadline())
                    .setCurrentEventStep(retained);
            response.onNext(ReadRealtimeEventPublicationResponse.newBuilder().setObservation(observation).build());
            response.onCompleted();
        }
    }
}
