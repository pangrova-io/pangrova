package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.Committed;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.Entered;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.Unavailable;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.VerifiedTransfer;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EncodedJournalIntent;
import org.pangrova.metastore.client.QueryJournalIntentCodec.ProviderEvent;
import org.pangrova.metastore.client.QueryJournalIntentCodec.Selector;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.QueryJournalMutationReceipt;
import org.pangrova.protocol.meta.v1.QueryJournalMutationRequest;
import org.pangrova.protocol.meta.v1.QueryJournalMutationResponse;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPhase;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPurpose;
import org.pangrova.protocol.meta.v1.ResolveQueryJournalRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercise both original event types with separate Coordinator and provider mTLS channels. */
record LiveJournalTransfer(MetaRoute execution, MetaClient writer, MetaClient storage, LocalJournalObjects objects) {
    enum Delivery { DIRECT, DROP_RECEIPT }

    record Published(TransferObject reference, OriginalReceipt custody, OriginalReceipt commit) {
        long revision() { return commit.receipt().getAppliedRevision(); }
    }

    record OriginalReceipt(EncodedJournalIntent original, QueryJournalMutationReceipt receipt) {
        void requireKnown(QueryJournalAuthorityClient client, Instant statusDeadline, MetaCallDeadline workflow) {
            var resolved = client.resolve(original, statusDeadline, workflow);
            assertEquals(receipt, assertInstanceOf(Committed.class, resolved, resolved::toString).receipt());
        }

        void requireDenied(QueryJournalAuthorityClient client, EncodedJournalIntent changed,
                MetaCallDeadline workflow) {
            assertEquals(original.operationId(), changed.operationId());
            assertNotEquals(original.intentSha256(), changed.intentSha256());
            var result = client.resolve(changed, original.originalDeadline(), workflow);
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                    assertInstanceOf(Unavailable.class, result, result::toString).reason());
        }
    }

    QueryJournalAuthorityClient coordinator() { return writer.queryJournalAuthority(execution); }
    QueryJournalAuthorityClient provider() { return storage.queryJournalAuthority(execution); }

    record Prepared(TransferObject reference, OriginalReceipt custody, EncodedJournalIntent commit, long verified) {}

    Prepared prepare(ProviderEvent event, long previous, Instant deadline, MetaCallDeadline workflow,
            Delivery delivery) throws IOException {
        var coordinator = coordinator();
        var provider = provider();
        var target = objects.target(event);
        var reserve = event.reserve(target, deadline);
        var selector = reserve.selector();
        boolean terminal = event.terminal();
        var proof = provider.currentProviderActor(deadline, workflow);
        var actor = provider.requireProviderActor(proof, workflow);
        long reserved = committed("reserve", coordinator.mutate(reserve, workflow), previous);
        var original = read(event, reserve, reserved, deadline, workflow);
        assertEquals(QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_RESERVED, original.observation().getPhase());
        assertTrue(original.acknowledged().isEmpty());
        requireTransferDenied(selector, terminal,
                QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_ORIGINAL_STARTED_CUSTODY, deadline, workflow);

        var startDeadline = MetaWireCodec.decodeInstant(original.observation().getObservationExpiresAt());
        var start = QueryJournalIntentCodec.start(selector, actor, terminal, startDeadline);
        var result = provider.mutate(start, workflow);
        var entered = assertInstanceOf(Entered.class, result, () -> "START " + result);
        long started = entered.receipt().getAppliedRevision();
        assertTrue(Long.compareUnsigned(started, reserved) > 0);
        var startSha = entered.claimStart(selector, proof, original, terminal, startDeadline, workflow);
        assertThrows(IllegalStateException.class,
                () -> entered.claimStart(selector, proof, original, terminal, startDeadline, workflow));
        provider.requireProviderActor(proof, workflow);
        assertTrue(original.remainingNanos(workflow) > 0);
        var startedProof = custodyRead(selector, terminal, started, startDeadline, workflow);
        assertEquals(QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_STARTED, startedProof.observation().getPhase());
        assertEquals(digest(startSha), startedProof.observation().getOriginalStartSha256());
        assertTrue(startedProof.acknowledged().isEmpty());
        var physical = objects.putOriginal(original.exactTarget(), event.canonicalBytes());

        // The immutable version has already been written. Only custody ACK has its own deadline.
        var timeout = Duration.ofSeconds(5);
        var custodyDeadline = MetaCallDeadline.absoluteAfter(timeout);
        var ack = QueryJournalIntentCodec.acknowledge(selector, actor, startSha, target, physical,
                terminal, custodyDeadline);
        var custodyWorkflow = MetaCallDeadline.start(custodyDeadline, timeout);
        var custody = publishReceipt(storage, ack, delivery, started, custodyWorkflow);
        var otherVersion = new TransferObject(target.target().acknowledged(UUID.randomUUID().toString()),
                target.contentSha256());
        custody.requireDenied(provider, QueryJournalIntentCodec.acknowledge(selector, actor, startSha,
                target, otherVersion, terminal, custodyDeadline), custodyWorkflow);
        custody.requireDenied(provider, QueryJournalIntentCodec.acknowledge(selector, actor, startSha,
                target, physical, terminal, custodyDeadline.minusMillis(1)), custodyWorkflow);
        long acknowledged = custody.receipt().getAppliedRevision();
        var selected = read(event, reserve, acknowledged, startDeadline, workflow);
        var observation = selected.observation();
        assertEquals(digest(startSha), observation.getOriginalStartSha256());
        assertEquals(digest(actor.certificateSha256()), observation.getOriginalStartCertificateSha256());
        assertEquals(actor.enrollmentRevision(), observation.getOriginalStartEnrollmentRevision());
        assertEquals(startDeadline, MetaWireCodec.decodeInstant(observation.getOriginalStartDeadline()));
        var reference = selected.acknowledged().orElseThrow();
        assertEquals(physical, reference);
        var acknowledgedProof = custodyRead(selector, terminal, acknowledged, startDeadline, workflow);
        assertEquals(QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_ACKNOWLEDGED,
                acknowledgedProof.observation().getPhase());
        assertEquals(reference, acknowledgedProof.acknowledged().orElseThrow());
        var forbidden = assertThrows(StatusRuntimeException.class,
                () -> acknowledgedProof.requirePhysicalVerification(workflow));
        assertEquals(Status.Code.DATA_LOSS, forbidden.getStatus().getCode());
        var expiry = MetaWireCodec.decodeInstant(observation.getObservationExpiresAt());
        workflow.limit(expiry);
        provider.requireProviderActor(proof, workflow);
        selected.requirePhysicalVerification(workflow);
        objects.requireOriginal(event, reference);
        selected.requirePhysicalVerification(workflow);
        var verify = QueryJournalIntentCodec.verify(selector, actor, startSha, target, reference,
                selector.draftSha256(), terminal, expiry);
        long verified = committed("VERIFY", provider.mutate(verify, workflow), acknowledged);
        var commit = QueryJournalIntentCodec.commit(selector, event.owner(), terminal, expiry);
        return new Prepared(reference, custody, commit, verified);
    }

    Published publish(ProviderEvent event, long previous, Instant deadline, MetaCallDeadline workflow,
            Delivery delivery) throws IOException {
        var ready = prepare(event, previous, deadline, workflow, delivery);
        var coordinator = coordinator();
        var commit = ready.commit();
        var selector = commit.selector();
        var expiry = commit.originalDeadline();
        boolean terminal = event.terminal();
        var committed = publishReceipt(writer, commit, delivery, ready.verified(), workflow);
        var otherDraft = new Selector(selector.queryId(), selector.eventId(), event.acceptanceSha256());
        committed.requireDenied(coordinator,
                QueryJournalIntentCodec.commit(otherDraft, event.owner(), terminal, expiry), workflow);
        committed.requireDenied(coordinator,
                QueryJournalIntentCodec.commit(selector, event.owner(), terminal, expiry.minusMillis(1)), workflow);
        requireTransferDenied(selector, terminal, QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER,
                expiry, workflow);
        requireTransferDenied(selector, terminal,
                QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_ORIGINAL_STARTED_CUSTODY, expiry, workflow);
        return new Published(ready.reference(), ready.custody(), committed);
    }

    void requireHeldInitial(Prepared prepared, Instant deadline, MetaCallDeadline workflow) throws IOException {
        var selector = prepared.commit().selector();
        requireTransferDenied(selector, false,
                QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER, deadline, workflow);
        var held = custodyRead(selector, false, prepared.verified(), deadline, workflow);
        assertEquals(QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_VERIFIED, held.observation().getPhase());
        assertEquals(prepared.reference(), held.acknowledged().orElseThrow());
        var forbidden = assertThrows(StatusRuntimeException.class, () -> held.requirePhysicalVerification(workflow));
        assertEquals(Status.Code.DATA_LOSS, forbidden.getStatus().getCode());
        prepared.custody().requireKnown(provider(), deadline, workflow);
        var resolution = coordinator().resolve(prepared.commit(), deadline, workflow);
        assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                assertInstanceOf(Unavailable.class, resolution, resolution::toString).reason());
        System.out.println("PASS previous epoch denied live transfer grant and commit receipt lookup, original custody "
                + "remains VERIFIED at " + prepared.verified());
    }

    private VerifiedTransfer custodyRead(Selector selector, boolean terminal, long revision,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var response = provider().readTransfer(selector, terminal,
                QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_ORIGINAL_STARTED_CUSTODY, deadline, workflow);
        var proof = assertInstanceOf(VerifiedTransfer.class, response, response::toString);
        proof.requireLive(workflow);
        assertEquals(revision, proof.observation().getPrimaryRevision());
        return proof;
    }

    private void requireTransferDenied(Selector selector, boolean terminal, QueryJournalTransferPurpose purpose,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var response = provider().readTransfer(selector, terminal, purpose, deadline, workflow);
        assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                assertInstanceOf(Unavailable.class, response, response::toString).reason());
    }

    private VerifiedTransfer read(ProviderEvent event, EncodedJournalIntent reserve, long revision,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var read = provider().readTransfer(reserve.selector(), event.terminal(),
                QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER, deadline, workflow);
        var selected = assertInstanceOf(VerifiedTransfer.class, read, () -> "transfer " + read);
        selected.requireLive(workflow);
        var observation = selected.observation();
        assertEquals(revision, observation.getPrimaryRevision());
        assertEquals(reserve.canonicalOriginalBody(), observation.getCanonicalOriginalReserveBody());
        assertEquals(digest(event.acceptanceSha256()), observation.getOriginalEventAcceptanceSha256());
        assertEquals(objects.target(event), selected.exactTarget());
        objects.requirePolicy(observation.getProviderPolicy());
        return selected;
    }

    private static long committed(String action, QueryJournalAuthorityClient.MutationResult result, long previous) {
        var committed = assertInstanceOf(Committed.class, result, () -> action + " " + result);
        long revision = committed.receipt().getAppliedRevision();
        assertTrue(Long.compareUnsigned(revision, previous) > 0, action);
        return revision;
    }

    private OriginalReceipt publishReceipt(MetaClient endpoint, EncodedJournalIntent action, Delivery delivery,
            long previous, MetaCallDeadline workflow) {
        var result = switch (delivery) {
            case DIRECT -> endpoint.queryJournalAuthority(execution).mutate(action, workflow);
            case DROP_RECEIPT -> new LostReceipt().verify(endpoint.channel(), execution, action, workflow);
        };
        var receipt = assertInstanceOf(Committed.class, result, result::toString).receipt();
        assertTrue(Long.compareUnsigned(receipt.getAppliedRevision(), previous) > 0);
        return new OriginalReceipt(action, receipt);
    }

    /** Suppress only a successfully decoded Rust mutation receipt before delivery to the SDK. */
    private static final class LostReceipt implements ClientInterceptor {
        private final List<Object> requests = new CopyOnWriteArrayList<>();
        private volatile QueryJournalMutationReceipt dropped;

        Committed verify(Channel transport, MetaRoute execution, EncodedJournalIntent action,
                MetaCallDeadline workflow) {
            var channel = ClientInterceptors.intercept(transport, this);
            var result = new QueryJournalAuthorityClient(channel, execution).mutate(action, workflow);
            var known = assertInstanceOf(Committed.class, result, result::toString);
            assertNotNull(dropped);
            assertEquals(dropped, known.receipt());
            assertEquals(2, requests.size());
            var sent = assertInstanceOf(QueryJournalMutationRequest.class, requests.get(0));
            var resolution = assertInstanceOf(ResolveQueryJournalRequest.class, requests.get(1));
            assertEquals(action.operationId(), sent.getOperationId());
            assertEquals(action.intentSha256(), sent.getIntentSha256());
            assertEquals(sent, resolution.getOriginal());
            assertEquals(sent.getAbsoluteDeadline(), resolution.getStatusDeadline());
            return known;
        }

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
                        private QueryJournalMutationReceipt pending;

                        @Override
                        public void onMessage(S message) {
                            if (message instanceof QueryJournalMutationResponse response && response.hasReceipt()) {
                                pending = response.getReceipt();
                                return;
                            }
                            super.onMessage(message);
                        }

                        @Override
                        public void onClose(Status status, Metadata trailers) {
                            if (status.isOk() && pending != null) {
                                dropped = pending;
                                super.onClose(Status.UNAVAILABLE, trailers);
                                return;
                            }
                            super.onClose(status, trailers);
                        }
                    }, headers);
                }
            };
        }
    }

    private static ByteString digest(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }
}
