package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.LanceCompactionJournal.Call;
import org.pangrova.metastore.client.LanceCompactionJournal.Closure;
import org.pangrova.metastore.client.LanceCompactionJournal.Join;
import org.pangrova.metastore.client.LanceCompactionJournal.Role;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.LanceCompactionFinalAssignment;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Target;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.meta.v1.CompactionPageObservation;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadCompactionPageRequest;
import org.pangrova.protocol.meta.v1.ReadCompactionPageResponse;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.protocol.catalog.enums.LanceFinalizationRole.OBSERVER;
import static org.pangrova.protocol.catalog.enums.LanceFinalizationRole.PRODUCER;

class LanceCompactionJournalTest {
    private static final String CERTIFICATE = "a1".repeat(32);
    private static final String INTENT = "b2".repeat(32);
    private static final CompactionPageClient.Key KEY = new CompactionPageClient.Key(
            new UUID(1, 1), new UUID(1, 2), 4, 0);
    private final Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
    private final ExecutionAnchor owner = new ExecutionAnchor(KEY.run().toString(), "coordinator", "process",
            9, now, now.plusSeconds(60));

    @Test
    void issuedWithoutDeliveredPermitNeverAuthorizesDispatchEvenIfTheOriginalCanBeRead() throws Exception {
        var service = new Service();
        var original = role(PRODUCER, Optional.empty());
        service.run(journal -> {
            assertThatThrownBy(() -> journal.issue(call(owner), original)).isInstanceOf(StatusRuntimeException.class);
            assertThat(service.reads).isZero();
            assertThat(journal.role(call(owner), INTENT, PRODUCER)).contains(original);
            assertThat(service.writes).isOne();
            assertThat(service.resolution.getOriginal()).isEqualTo(service.write);
        });
    }

    @Test
    void exactObserverReleaseAndRetentionSurviveLostAcknowledgmentsButNotAnOwnerChange() throws Exception {
        var service = new Service();
        var released = role(OBSERVER, Optional.of(new Join("af".repeat(32), "ab".repeat(32),
                ByteString.copyFromUtf8("observer-release"),
                Optional.of(new Closure(ByteString.copyFrom(new byte[]{1, 2}), "ef".repeat(32))))));
        service.run(journal -> {
            journal.join(call(owner), released);
            assertThat(service.reads).isOne();
            assertThat(service.resolution.getOriginal()).isEqualTo(service.write);
            var renewed = new ExecutionAnchor(KEY.run().toString(), "coordinator", "process",
                    9, now, now.plusSeconds(120));
            assertThat(journal.role(call(renewed), INTENT, OBSERVER)).contains(released);
            var replacement = new ExecutionAnchor(KEY.run().toString(), "coordinator", "other-process",
                    10, now, now.plusSeconds(120));
            assertThatThrownBy(() -> journal.role(call(replacement), INTENT, OBSERVER))
                    .isInstanceOf(RuntimeException.class);
            assertThat(service.writes).isOne();
        });
    }

    @Test
    void mismatchedPublicationIsNotSuccessAndCannotBeResubmitted() throws Exception {
        var service = new Service();
        service.corrupt = true;
        var adoption = new LanceCompactionJournal.Adoption(INTENT, "cc".repeat(32), 10, "aa".repeat(32),
                new Closure(ByteString.EMPTY, "dd".repeat(32)), 3, 1, "after");
        service.run(journal -> {
            assertThatThrownBy(() -> journal.adopt(call(owner), adoption)).isInstanceOf(StatusRuntimeException.class);
            assertThat(service.reads).isOne();
            assertThat(service.writes).isOne();
        });
    }

    private Call call(ExecutionAnchor current) {
        var deadline = MetaCallDeadline.absoluteAfter(Duration.ofSeconds(5));
        return new Call(new DdlOwner(current, CERTIFICATE, 1), deadline,
                MetaCallDeadline.start(deadline, Duration.ofSeconds(5)));
    }

    private Role role(LanceFinalizationRole role, Optional<Join> joined) {
        var producer = target("producer", 1);
        var observer = target("observer", 2);
        var deadline = now.plusSeconds(30).toEpochMilli();
        var assignment = new LanceCompactionFinalAssignment(
                new LanceCompactionFinalWorkerLease(owner, 3, deadline, producer, observer, PRODUCER, 64, 128),
                URI.create("https://worker-a:443" + LanceCompactionFinalCommand.PATH),
                new LanceCompactionFinalWorkerLease(owner, 3, deadline, producer, observer, OBSERVER, 96, 128),
                URI.create("https://worker-b:443" + LanceCompactionFinalCommand.PATH));
        var command = new LanceCompactionFinalCommand(1, role, KEY.run(), INTENT,
                "0f".repeat(16), "cd".repeat(32));
        return new Role(assignment, command, joined);
    }

    private static Target target(String id, long generation) {
        return new Target(id, new WorkerExecutionIdentity(new UUID(1, generation).toString(),
                new UUID(2, generation).toString()));
    }

    private final class Service extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        private SourceAuthorityMutationRequest write;
        private ResolveSourceAuthorityRequest resolution;
        private int writes;
        private int reads;
        private boolean corrupt;

        void run(Consumer<LanceCompactionJournal> scenario) throws Exception {
            var name = InProcessServerBuilder.generateName();
            var server = InProcessServerBuilder.forName(name).directExecutor().addService(this).build().start();
            var channel = InProcessChannelBuilder.forName(name).directExecutor().disableRetry().build();
            try {
                var route = new MetaRoute(new byte[]{1}, new byte[]{2},
                        ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
                var certificate = ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(CERTIFICATE));
                scenario.accept(new CompactionPageClient(channel, route, certificate).lance(KEY));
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
            response.onError(Status.UNAVAILABLE.asRuntimeException());
        }

        @Override
        public void resolveSourceAuthority(ResolveSourceAuthorityRequest request,
                StreamObserver<ResolveSourceAuthorityResponse> response) {
            resolution = request;
            response.onError(Status.UNAVAILABLE.asRuntimeException());
        }

        @Override
        public void readCompactionPage(ReadCompactionPageRequest request,
                StreamObserver<ReadCompactionPageResponse> response) {
            reads++;
            int header = SourceCatalogIntentCodec.encode(out ->
                    SourceCatalogIntentCodec.writeOwner(out, call(owner).owner())).length;
            var body = write.getCompactionPage().getCanonicalOriginalBody().substring(header);
            var page = CompactionPageObservation.newBuilder().setSelection(request)
                    .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(5))
                    .setObservedAt(MetaWireCodec.encodeInstant(Instant.now().truncatedTo(ChronoUnit.MICROS)))
                    .setObservationExpiresAt(request.getAbsoluteDeadline())
                    .setOriginal(corrupt ? body.substring(1) : body);
            response.onNext(ReadCompactionPageResponse.newBuilder().setObservation(page).build());
            response.onCompleted();
        }
    }
}
