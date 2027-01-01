package org.pangrova.metastore.client;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.Context;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.CopySourceAuthorityClient.Action;
import org.pangrova.metastore.client.CopySourceAuthorityClient.Attempt;
import org.pangrova.metastore.client.CopySourceAuthorityClient.Observation;
import org.pangrova.metastore.client.CopySourceAuthorityClient.Proof;
import org.pangrova.metastore.client.CopySourceAuthorityClient.Target;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.protocol.meta.v1.ReadFileRegistryRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Lose only a committed reply on a real mTLS channel. Status must carry the exact original. */
record LiveCopyFaults(MetaClient client, MetaRoute source, SourceCatalogIntentCodec.DdlOwner owner, long epoch) {
    private static final Duration LIMIT = Duration.ofSeconds(10);

    void exercise() {
        var root = attempt("faults-source", "11");
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        var selected = client.fileRegistryAuthority(source).findStorageProfileCurrent(
                "incoming", end, MetaCallDeadline.start(end, LIMIT));
        var profile = assertInstanceOf(Found.class, selected, selected::toString);
        var current = assertInstanceOf(FileRegistryAuthorityClient.StorageProfileSnapshot.class, profile.value());
        var target = new Target(current.name(), current.incarnationId(), current.revision(),
                "s3://" + current.bucket() + "/data/file", "s3://managed/root", "22".repeat(32));
        var proof = new Proof("version-one", "33".repeat(32), 123);
        assertTrue(lose(root, new CopySourceAuthorityClient.Issue(target)).proof().isEmpty());
        assertTrue(lose(root, new CopySourceAuthorityClient.Redeem(target)).proof().isEmpty());
        assertEquals(proof, lose(root, new CopySourceAuthorityClient.Record(target, proof)).proof().orElseThrow());
        assertEquals(proof, lose(attempt("faults-leaf", "44"),
                new CopySourceAuthorityClient.Frozen(root.attemptId())).proof().orElseThrow());
    }

    private Attempt attempt(String task, String digest) {
        return new Attempt(owner.anchor(), "tenant-a", "alice", task, epoch,
                owner.anchor().expiresAt().toEpochMilli(), digest.repeat(32));
    }

    void recover() {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var copies = client.fileRegistryAuthority(source).copySources();
        var identity = new SourceCoordinatorActor(HexFormat.of().parseHex(owner.coordinatorCertificate()),
                owner.enrollmentRevision(), owner.anchor().ownerId(), owner.anchor().ownerIncarnation());
        var recovered = copies.recover(identity, owner.anchor(), "tenant-a", "alice", "staging-one", epoch,
                deadline, MetaCallDeadline.start(deadline, LIMIT));
        var row = assertInstanceOf(Found.class, recovered, recovered::toString);
        var observed = assertInstanceOf(Observation.class, row.value());
        assertEquals(new Proof("version-one", "bb".repeat(32), 123), observed.proof().orElseThrow());
        // A takeover proves custody, never a second dispatch under a recovery-only owner.
        var blocked = copies.apply(identity, attempt("after-takeover", "55"),
                new CopySourceAuthorityClient.Frozen("staging-one"), deadline, MetaCallDeadline.start(deadline, LIMIT));
        var reason = assertInstanceOf(FileRegistryAuthorityClient.Rejected.class, blocked, blocked::toString);
        assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, reason.reason());
    }

    private Observation execute(CopySourceAuthorityClient copies, Attempt attempt, Action action) {
        var identity = new SourceCoordinatorActor(HexFormat.of().parseHex(owner.coordinatorCertificate()),
                owner.enrollmentRevision(), owner.anchor().ownerId(), owner.anchor().ownerIncarnation());
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var outcome = copies.apply(identity, attempt, action, deadline, MetaCallDeadline.start(deadline, LIMIT));
        var found = assertInstanceOf(Found.class, outcome, outcome::toString);
        return assertInstanceOf(Observation.class, found.value());
    }

    private Observation lose(Attempt attempt, Action action) {
        var lost = new Lost();
        var copies = new FileRegistryAuthorityClient(ClientInterceptors.intercept(client.channel(), lost),
                source).copySources();
        // A cancelled call cannot emit a command or leave a half-visible admission.
        try (var cancelled = Context.current().withCancellation()) {
            cancelled.cancel(new IllegalStateException("Cancelled before dispatch"));
            var failure = assertThrows(StatusRuntimeException.class,
                    () -> cancelled.call(() -> execute(copies, attempt, action)));
            assertEquals(Status.Code.CANCELLED, failure.getStatus().getCode());
            assertTrue(lost.requests.isEmpty());
        }
        var actual = execute(copies, attempt, action);
        assertTrue(lost.committed);
        assertEquals(3, lost.requests.size());
        var original = assertInstanceOf(SourceAuthorityMutationRequest.class, lost.requests.get(0));
        var status = assertInstanceOf(ResolveSourceAuthorityRequest.class, lost.requests.get(1));
        var read = assertInstanceOf(ReadFileRegistryRequest.class, lost.requests.get(2));
        assertEquals(original, status.getOriginal());
        assertTrue(read.hasCopySource());
        assertEquals(original.getRoute(), read.getRoute());
        return actual;
    }

    private static final class Lost implements ClientInterceptor {
        private final List<Object> requests = new CopyOnWriteArrayList<>();
        private volatile boolean committed;

        @Override
        public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method, CallOptions options, Channel next) {
            return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
                @Override
                public void sendMessage(Q request) {
                    requests.add(request);
                    super.sendMessage(request);
                }

                @Override
                public void start(Listener<S> listener, Metadata headers) {
                    super.start(new SimpleForwardingClientCallListener<>(listener) {
                        private boolean suppress;

                        @Override
                        public void onMessage(S response) {
                            if (response instanceof SourceAuthorityMutationResponse reply && reply.hasReceipt()) {
                                suppress = true;
                            } else {
                                super.onMessage(response);
                            }
                        }

                        @Override
                        public void onClose(Status status, Metadata trailers) {
                            if (status.isOk() && suppress) {
                                committed = true;
                                super.onClose(Status.UNAVAILABLE, trailers);
                            } else {
                                super.onClose(status, trailers);
                            }
                        }
                    }, headers);
                }
            };
        }
    }
}
