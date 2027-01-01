package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.LineageDeliveryObservation;
import org.pangrova.protocol.meta.v1.QueryJournalServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadLineageDeliveryRequest;
import org.pangrova.protocol.meta.v1.ReadLineageDeliveryResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Durable namespace-scoped delivery. A read is never proof of exclusive ownership. */
@Internal
public final class LineageDeliveryClient {
    private static final int MAX_CLAIM_MS = 300_000;
    private static final int MAX_FRAME = 64 * 1024;
    private static final int MAX_BODY = 24 * 1024;
    private static final String INVALID = "Invalid Meta lineage delivery";
    private static final byte[] DOMAIN = ascii("PANGROVA-META-LINEAGE-STREAM-V17\0");
    private static final MethodDescriptor<ReadLineageDeliveryRequest, ReadLineageDeliveryResponse> READ =
            MetaWireCodec.boundedResponse(QueryJournalServiceGrpc.getReadLineageDeliveryMethod(),
                    ReadLineageDeliveryResponse.parser(), MAX_FRAME);
    private final Channel channel;
    private final ReadRoute route;
    private final ByteString certificate;

    LineageDeliveryClient(Channel channel, MetaRoute route, ByteString certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = Objects.requireNonNull(certificate);
        SourceAuthorityChecks.requireNonzeroDigest(certificate.toByteArray(), "Coordinator certificate");
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Invalid lineage source route");
        }
    }

    public record Event(String namespace, String queryId, boolean terminal, ByteString body) {
        public Event {
            if (body.isEmpty() || body.size() > MAX_BODY || namespace.isBlank() || queryId.isBlank()
                    || namespace.indexOf(0) >= 0 || queryId.indexOf(0) >= 0) {
                throw new IllegalArgumentException(INVALID);
            }
        }

        ByteString digest() {
            return ByteString.copyFrom(hash(new byte[0], body.toByteArray()));
        }

        ByteString identity() {
            return ByteString.copyFrom(hash(DOMAIN, encode(out -> {
                text(out, namespace, 256);
                text(out, queryId, 256);
                out.writeByte(terminal ? 2 : 1);
            })));
        }
    }

    public record Candidate(Event event, long revision) {}

    public record Head(long pending, Optional<Candidate> first) {}

    /** Read one candidate under the current process lease, including all blocked sends in the count. */
    public Head head(String namespace, Instant deadline, MetaCallDeadline workflow) {
        workflow.limit(deadline);
        var request = ReadLineageDeliveryRequest.newBuilder().setSourceRoute(route).setNamespace(namespace)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var reply = MetaClient.unary(channel, READ, request, MAX_FRAME, workflow);
        if (reply.hasUnavailable()) {
            var reason = SourceAuthorityChecks.requireReason(reply.getUnavailable());
            throw new IllegalStateException("Lineage outbox unavailable: " + reason);
        }
        if (!reply.hasObservation()) throw invalid(INVALID);
        return checked(request, reply.getObservation(), workflow);
    }

    static Head checked(ReadLineageDeliveryRequest request, LineageDeliveryObservation row, MetaCallDeadline workflow) {
        if (!row.hasPending() || row.getPending() < 0 || !row.hasApplied() || !row.hasObservedAt()
                || !row.hasObservationExpiresAt() || !row.getNamespace().equals(request.getNamespace())) {
            throw invalid(INVALID);
        }
        var deadline = MetaWireCodec.decodeInstant(request.getAbsoluteDeadline());
        var observed = ReadObservationChecks.requireReadCut(request.getSourceRoute(), row.getSourceRoute(),
                row.getApplied(), row.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed, row.getObservationExpiresAt(), deadline, INVALID));
        if (!row.hasCandidate()) return new Head(row.getPending(), Optional.empty());
        var first = row.getCandidate();
        var event = new Event(row.getNamespace(), first.getQueryId(), first.getTerminal(), first.getFrozenFact());
        if (row.getPending() == 0 || !event.digest().equals(first.getPayloadSha256())
                || first.getEventRevision() <= 0 || first.getEventRevision() > row.getApplied().getIndex()) {
            throw invalid(INVALID);
        }
        return new Head(row.getPending(), Optional.of(new Candidate(event, first.getEventRevision())));
    }

    public void append(Event event, CurrentCoordinatorEnrollment actor, Instant deadline, MetaCallDeadline workflow) {
        submit(new Change(event, 1, 0, 0), actor, deadline, workflow);
    }

    public long claim(Candidate first, long leaseMs, CurrentCoordinatorEnrollment actor, Instant deadline,
            MetaCallDeadline workflow) {
        return submit(new Change(first.event(), 2, first.revision(), leaseMs), actor, deadline, workflow);
    }

    public void acknowledge(Event event, long token, CurrentCoordinatorEnrollment actor, Instant deadline,
            MetaCallDeadline workflow) {
        submit(new Change(event, 3, token, 0), actor, deadline, workflow);
    }

    public void release(Event event, long token, CurrentCoordinatorEnrollment actor, Instant deadline,
            MetaCallDeadline workflow) {
        submit(new Change(event, 4, token, 0), actor, deadline, workflow);
    }

    private long submit(Change change, CurrentCoordinatorEnrollment actor, Instant deadline,
            MetaCallDeadline workflow) {
        if (!certificate.equals(actor.getCertificateSha256()) || actor.getEnrollmentRevision() <= 0) {
            throw new IllegalStateException("Lineage actor differs from the selected Coordinator");
        }
        var request = change.request(route, actor, deadline, UUID.randomUUID());
        var receipt = SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME);
        return change.check(request, receipt, workflow);
    }

    record Change(Event event, int action, long expected, long leaseMs) {
        Change {
            if (action < 1 || action > 4 || (action == 1 ? expected != 0 : expected <= 0)
                    || (action == 2 ? leaseMs < 1 || leaseMs > MAX_CLAIM_MS : leaseMs != 0)) {
                throw new IllegalArgumentException(INVALID);
            }
        }

        SourceAuthorityMutationRequest request(ReadRoute route, CurrentCoordinatorEnrollment actor,
                Instant deadline, UUID attempt) {
            var operation = ByteString.copyFrom(encode(out -> {
                out.writeLong(attempt.getMostSignificantBits());
                out.writeLong(attempt.getLeastSignificantBits());
            }));
            var body = encode(out -> {
                actor.getCertificateSha256().writeTo(out);
                out.writeLong(actor.getEnrollmentRevision());
                text(out, event.namespace(), 256);
                text(out, event.queryId(), 256);
                out.writeBoolean(event.terminal());
                event.digest().writeTo(out);
                out.writeByte(action);
                if (action == 1) frame(out, event.body().toByteArray());
                else out.writeLong(expected);
                if (action == 2) out.writeLong(leaseMs);
            });
            var command = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_LINEAGE_DELIVERY_VALUE, operation, body, deadline);
            return SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                    .setLineageDelivery(command.envelope()).build();
        }

        long check(SourceAuthorityMutationRequest request, SourceAuthorityMutationReceipt receipt,
                MetaCallDeadline workflow) {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            var fact = receipt.getLineageDelivery();
            long claim = action == 2 ? receipt.getAppliedRevision() : expected;
            if (!receipt.hasLineageDelivery() || fact.getAction() != action || fact.getClaimRevision() != claim
                    || !fact.getPayloadSha256().equals(event.digest())
                    || !fact.getEventSha256().equals(event.identity())
                    || receipt.getAppliedRevision() <= expected || fact.hasClaimExpiresAt() != (action == 2)) {
                throw invalid(INVALID);
            }
            if (action == 2) {
                var expires = ReadObservationChecks.requireInstant(fact.getClaimExpiresAt(), INVALID);
                if (expires.isAfter(Instant.now().plusMillis(leaseMs))) throw invalid(INVALID);
                workflow.limit(expires);
            }
            return claim;
        }
    }
}
