package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Context;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;

import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

final class MetaUnaryInvokerTest {
    private static final Duration CAP = Duration.ofSeconds(10);
    private static final MetaRoute SOURCE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    private static final String CERTIFICATE = "11".repeat(32);
    private static final SourceAuthorityMutationRequest REQUEST = SourceAuthorityMutationRequest.getDefaultInstance();
    // A cancelled gRPC context may suppress server delivery even when a call was created.
    // Reject the first transport interaction, before gRPC can hide that distinction.
    private static final Channel NO_DISPATCH = new Channel() {
        @Override
        public <Q, S> ClientCall<Q, S> newCall(MethodDescriptor<Q, S> method, CallOptions options) {
            return fail("Unexpected dispatch of " + method.getFullMethodName());
        }

        @Override
        public String authority() {
            return "localhost";
        }
    };

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void boundedRequestStopsBeforeCreatingACall(boolean interrupt) {
        var method = SourceAuthorityChecks.mutationMethod(1024);
        var workflow = MetaCallDeadline.start(Instant.now().plus(CAP), CAP);
        assertCancelled(interrupt, () -> MetaClient.unary(NO_DISPATCH, method, REQUEST, 1024, workflow));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void freshDeadlineStopsBeforeCreatingACall(boolean interrupt) {
        var method = SourceAuthorityChecks.mutationMethod(1024);
        var deadline = Instant.now().plus(CAP);
        assertCancelled(interrupt, () -> MetaUnaryInvoker.invoke(NO_DISPATCH, method, REQUEST, deadline, CAP,
                "invalid response", response -> fail("Unexpected response")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void existingDeadlineStopsBeforeRecordingAPendingMutation(boolean interrupt) {
        var method = SourceAuthorityChecks.mutationMethod(1024);
        var workflow = MetaCallDeadline.start(Instant.now().plus(CAP), CAP);
        assertCancelled(interrupt, () -> MetaUnaryInvoker.invoke(NO_DISPATCH, method, REQUEST, workflow,
                () -> fail("Unexpected pending mutation"), "invalid response",
                response -> fail("Unexpected response")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void localCancellationDoesNotReportAnUnknownIcebergCommit(boolean interrupt) {
        var deadline = Instant.now().plus(CAP);
        var workflow = MetaCallDeadline.start(deadline, CAP);
        assertCancelled(interrupt, () -> mutateIceberg(deadline, workflow));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void localCancellationStopsFileMutationAndResolution(boolean interrupt) {
        var deadline = Instant.now().plus(CAP);
        var workflow = MetaCallDeadline.start(deadline, CAP);
        assertCancelled(interrupt, () -> mutateFile(deadline, workflow));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void icebergReadHonorsLocalCancellationBeforeDispatch(boolean interrupt) {
        var client = new ManagedIcebergCatalogAuthorityClient(NO_DISPATCH, SOURCE, CERTIFICATE);
        var deadline = Instant.now().plus(CAP);
        var workflow = MetaCallDeadline.start(deadline, CAP);
        assertCancelled(interrupt, () -> client.read("tenant-a", "alice", "lake", "inc", 3,
                new ManagedIcebergCatalogAuthorityClient.ListNamespaces(), deadline, workflow));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void expiryAtDispatchDoesNotStartAStatusBudget(boolean file) {
        var now = Instant.now();
        var deadline = now.plus(CAP);
        var samples = new AtomicInteger();
        // One initial sample and two limit checks succeed. Expire at the final dispatch check.
        var workflow = MetaCallDeadline.fromOriginalSample(deadline, CAP, now, 0, now, () -> now,
                () -> samples.incrementAndGet() < 4 ? 0 : CAP.toNanos());
        var failure = assertThrows(StatusRuntimeException.class, () -> {
            if (file) {
                mutateFile(deadline, workflow);
            } else {
                mutateIceberg(deadline, workflow);
            }
        });
        assertEquals(Status.Code.DEADLINE_EXCEEDED, failure.getStatus().getCode());
        assertEquals(4, samples.get(), "A local rejection cannot initiate a status read");
    }

    private static void mutateIceberg(Instant deadline, MetaCallDeadline workflow) {
        var client = new ManagedIcebergCatalogAuthorityClient(NO_DISPATCH, SOURCE, CERTIFICATE);
        var intent = client.intent("tenant-a", "alice", "lake", "inc", 3,
                new ManagedIcebergCatalogIntentCodec.CreateNamespace("raw", Map.of("owner", "data")));
        client.mutate(intent, ByteString.copyFromUtf8("op-1"), deadline, workflow);
    }

    private static void mutateFile(Instant deadline, MetaCallDeadline workflow) {
        var actor = new SourceFileRegistryIntentCodec.CoordinatorActor(
                HexFormat.of().parseHex(CERTIFICATE), 3, "coord", "inc");
        var client = new FileRegistryAuthorityClient(NO_DISPATCH, SOURCE);
        client.mutateStorageProfile(actor, new SourceFileRegistryIntentCodec.Unregister("media"),
                ByteString.copyFromUtf8("op-2"), deadline, workflow);
    }

    private static void assertCancelled(boolean interrupt, Runnable call) {
        try (var context = Context.current().withCancellation()) {
            context.run(() -> {
                if (interrupt) Thread.currentThread().interrupt();
                else context.cancel(null);
                try {
                    var failure = assertThrows(StatusRuntimeException.class, call::run);
                    assertEquals(Status.Code.CANCELLED, failure.getStatus().getCode());
                    assertEquals(interrupt, Thread.currentThread().isInterrupted());
                } finally {
                    if (interrupt) Thread.interrupted();
                }
            });
        }
    }
}
