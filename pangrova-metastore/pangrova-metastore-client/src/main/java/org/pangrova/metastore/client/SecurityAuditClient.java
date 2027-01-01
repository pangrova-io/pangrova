package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadSecurityAuditRequest;
import org.pangrova.protocol.meta.v1.ReadSecurityAuditResponse;
import org.pangrova.protocol.meta.v1.SecurityAuditPage;
import org.pangrova.protocol.meta.v1.SecurityAuditRecord;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collector;
import java.util.stream.Collectors;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Internal compliance event store. A Coordinator lease is required on every page. */
@Internal
public final class SecurityAuditClient {
    private static final int MAX_PAGE = 8;
    private static final int MAX_EVENT_BYTES = 48 * 1024;
    private static final int MAX_TYPE_BYTES = 96;
    private static final int MIN_CURSOR_BYTES = Long.BYTES + Integer.BYTES + Short.BYTES + 1;
    private static final int MAX_CURSOR_BYTES = Long.BYTES + Integer.BYTES + Short.BYTES + 256;
    private static final int MAX_FRAME = 512 * 1024;
    private static final String INVALID = "Invalid Meta security audit event";
    private static final byte[] DOMAIN = ascii("PANGROVA-META-SECURITY-AUDIT-V17\0");
    private static final MethodDescriptor<ReadSecurityAuditRequest, ReadSecurityAuditResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadSecurityAuditMethod(),
                    ReadSecurityAuditResponse.parser(), MAX_FRAME);

    private final Channel channel;
    private final ReadRoute route;
    private final ByteString certificate;

    SecurityAuditClient(Channel channel, MetaRoute route, ByteString certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = Objects.requireNonNull(certificate);
        SourceAuthorityChecks.requireNonzeroDigest(certificate.toByteArray(), "Coordinator certificate");
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Invalid security audit source route");
        }
    }

    public record Event(String id, Instant at, String type, String principal, ByteString body) {
        public Event {
            Objects.requireNonNull(at);
            if (body.isEmpty() || body.size() > MAX_EVENT_BYTES) throw new IllegalArgumentException(INVALID);
        }

        byte[] canonical() {
            return encode(out -> {
                text(out, id, 256);
                out.writeLong(at.getEpochSecond());
                out.writeInt(at.getNano());
                text(out, type, MAX_TYPE_BYTES);
                out.writeBoolean(principal != null);
                if (principal != null) text(out, principal, 1024);
                frame(out, body.toByteArray());
            });
        }

        ByteString digest() {
            return ByteString.copyFrom(hash(DOMAIN, canonical()));
        }

        ByteString cursor() {
            return ByteString.copyFrom(encode(out -> {
                out.writeLong(~(at.getEpochSecond() ^ Long.MIN_VALUE));
                out.writeInt(~at.getNano());
                text(out, id, 256);
            }));
        }

        SourceAuthorityMutationRequest request(ReadRoute target, CurrentCoordinatorEnrollment actor,
                Instant deadline, UUID attempt) {
            var operation = ByteString.copyFrom(encode(out -> {
                out.writeLong(attempt.getMostSignificantBits());
                out.writeLong(attempt.getLeastSignificantBits());
            }));
            var command = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_SECURITY_AUDIT_VALUE, operation, encode(out -> {
                        actor.getCertificateSha256().writeTo(out);
                        out.writeLong(actor.getEnrollmentRevision());
                        out.write(canonical());
                    }), deadline);
            return SourceAuthorityChecks.original(target, operation, command.intentSha256(), deadline)
                    .setSecurityAudit(command.envelope()).build();
        }
    }

    /** Appends one event and resolves an uncertain reply against the same original operation. */
    public void append(Event event, CurrentCoordinatorEnrollment actor, Instant deadline, MetaCallDeadline workflow) {
        if (!certificate.equals(actor.getCertificateSha256()) || actor.getEnrollmentRevision() <= 0) {
            throw new IllegalStateException("Audit actor differs from the selected Coordinator");
        }
        var request = event.request(route, actor, deadline, UUID.randomUUID());
        var receipt = SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME);
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!receipt.hasSecurityAudit() || !receipt.getSecurityAudit().getEventSha256().equals(event.digest())) {
            throw invalid(INVALID);
        }
    }

    public record Filter(String principal, String type, Instant from, Instant through, int limit) {}

    /** Returns matching records in descending event time under a fixed first-page revision. */
    public List<Event> list(Filter filter, Instant deadline, MetaCallDeadline workflow) {
        return collect(filter, deadline, workflow, Collectors.toUnmodifiableList());
    }

    /** Verify each page, including empty filtered pages, before completing a single ordered reduction. */
    public <A, R> R collect(Filter filter, Instant deadline, MetaCallDeadline workflow,
            Collector<Event, A, R> collector) {
        if (filter.limit() <= 0) throw new IllegalArgumentException("Expected a positive audit limit");
        var query = ReadSecurityAuditRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        if (filter.principal() != null) query.setPrincipal(filter.principal());
        if (filter.type() != null) query.setEventType(filter.type());
        if (filter.from() != null) query.setFrom(MetaWireCodec.encodeInstant(filter.from()));
        if (filter.through() != null) query.setThrough(MetaWireCodec.encodeInstant(filter.through()));
        var state = collector.supplier().get();
        var add = collector.accumulator();
        int remaining = filter.limit();
        workflow.limit(deadline);
        do {
            var request = query.setLimit(Math.min(remaining, MAX_PAGE)).build();
            var response = MetaClient.unary(channel, READ, request, MAX_FRAME, workflow);
            if (response.hasUnavailable()) {
                var reason = SourceAuthorityChecks.requireReason(response.getUnavailable());
                throw new IllegalStateException("Security audit unavailable: " + reason);
            }
            if (!response.hasPage()) throw invalid(INVALID);
            var page = response.getPage();
            var events = checked(request, page, workflow);
            for (var event : events) add.accept(state, event);
            remaining -= events.size();
            if (page.getNext().isEmpty()) break;
            query.setAfter(page.getNext()).setAtRevision(page.getAtRevision());
        } while (remaining > 0);
        workflow.requireLive();
        var result = collector.finisher().apply(state);
        workflow.requireLive();
        return result;
    }

    static List<Event> checked(ReadSecurityAuditRequest request, SecurityAuditPage page, MetaCallDeadline workflow) {
        requireSelection(request, page, workflow);
        var rows = new ArrayList<Event>();
        ByteString previous = request.getAfter();
        var order = ByteString.unsignedLexicographicalComparator();
        for (var row : page.getEventsList()) {
            var event = checkedRow(request, page, row);
            var key = event.cursor();
            if (order.compare(previous, key) >= 0) throw invalid(INVALID);
            previous = key;
            rows.add(event);
        }
        var next = page.getNext();
        if (!next.isEmpty() && (next.size() < MIN_CURSOR_BYTES || next.size() > MAX_CURSOR_BYTES
                || order.compare(next, previous) < 0 || order.compare(next, request.getAfter()) <= 0)) {
            throw invalid(INVALID);
        }
        return rows;
    }

    private static void requireSelection(ReadSecurityAuditRequest request,
            SecurityAuditPage page, MetaCallDeadline workflow) {
        if (!page.hasSelection() || !request.equals(page.getSelection()) || !page.hasApplied()
                || !page.hasObservedAt() || !page.hasObservationExpiresAt() || page.getAtRevision() <= 0
                || page.getAtRevision() > page.getApplied().getIndex() || page.getEventsCount() > request.getLimit()
                || (request.getAtRevision() == 0 ? page.getAtRevision() != page.getApplied().getIndex()
                        : page.getAtRevision() != request.getAtRevision())) {
            throw invalid(INVALID);
        }
        var deadline = MetaWireCodec.decodeInstant(request.getAbsoluteDeadline());
        var observed = ReadObservationChecks.requireReadCut(request.getRoute(), page.getSelection().getRoute(),
                page.getApplied(), page.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(
                observed, page.getObservationExpiresAt(), deadline, INVALID));
    }

    private static Event checkedRow(ReadSecurityAuditRequest request, SecurityAuditPage page, SecurityAuditRecord row) {
        if (row.getRevision() <= 0 || row.getRevision() > page.getAtRevision() || !row.hasAt()) {
            throw invalid(INVALID);
        }
        var event = new Event(row.getEventId(), MetaWireCodec.decodeInstant(row.getAt()),
                row.getEventType(), row.hasPrincipal() ? row.getPrincipal() : null, row.getFrozenBody());
        if (!event.digest().equals(row.getEventSha256())
                || (request.hasFrom() && event.at().isBefore(MetaWireCodec.decodeInstant(request.getFrom())))
                || (request.hasThrough() && event.at().isAfter(MetaWireCodec.decodeInstant(request.getThrough())))
                || (request.hasPrincipal() && !request.getPrincipal().equals(event.principal()))
                || (request.hasEventType() && !request.getEventType().equals(event.type()))) {
            throw invalid(INVALID);
        }
        return event;
    }
}
