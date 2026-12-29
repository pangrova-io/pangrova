package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ListQueryTerminalAuditsRequest;
import org.pangrova.protocol.meta.v1.ListQueryTerminalAuditsResponse;
import org.pangrova.protocol.meta.v1.QueryJournalServiceGrpc;
import org.pangrova.protocol.meta.v1.QueryTerminalAuditCandidate;
import org.pangrova.protocol.meta.v1.QueryTerminalAuditPage;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.util.HashSet;

/** One issuer's ordered traversal of immutable terminal candidates under one authorization revision. */
final class QueryTerminalAuditPages {
    private static final int PAGE_SIZE = 16;
    private static final int MAX_BYTES = 32 * 1024;
    private static final String INVALID = "Invalid query terminal audit page";
    private static final MethodDescriptor<ListQueryTerminalAuditsRequest, ListQueryTerminalAuditsResponse> LIST =
            MetaWireCodec.boundedResponse(QueryJournalServiceGrpc.getListQueryTerminalAuditsMethod(),
                    ListQueryTerminalAuditsResponse.parser(), MAX_BYTES);

    private QueryTerminalAuditPages() {}

    static QueryTerminalAuditPage read(Channel channel, ReadRoute source, ReadRoute execution,
            SourceCatalogAuthorityClient.ActiveTenantMembership subject, QueryTerminalAuditPage previous,
            MetaCallDeadline workflow) {
        subject.requireLive();
        workflow.limit(subject.expiresAt());
        var builder = ListQueryTerminalAuditsRequest.newBuilder()
                .setSourceRoute(source).setExecutionRoute(execution)
                .setTenant(subject.tenant()).setPrincipal(subject.principal())
                .setAuthorizationRevision(subject.authorizationRevision()).setLimit(PAGE_SIZE)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(subject.expiresAt()));
        if (previous != null) {
            builder.setThroughRevision(previous.getThroughRevision()).setAfterQueryId(last(previous).getQueryId());
        }
        var request = builder.build();
        var response = MetaClient.unary(channel, LIST, request, MAX_BYTES, workflow);
        if (response.hasUnavailable()) {
            var reason = SourceAuthorityChecks.requireReason(response.getUnavailable());
            throw Status.UNAVAILABLE.withDescription("Terminal audit listing unavailable: " + reason)
                    .asRuntimeException();
        }
        if (!response.hasPage()) throw invalid();
        var page = response.getPage();
        verify(request, page, previous);
        var observed = ReadObservationChecks.requireReadCut(source, page.getSourceRoute(),
                page.getApplied(), page.getObservedAt(), subject.expiresAt());
        var expires = ReadObservationChecks.requireExpiry(observed, page.getObservationExpiresAt(),
                subject.expiresAt(), INVALID);
        workflow.limit(expires);
        return page;
    }

    static void verify(ListQueryTerminalAuditsRequest request, QueryTerminalAuditPage page,
            QueryTerminalAuditPage previous) {
        verifySubject(request, page);
        verifyWindow(request, page);
        verifyCursor(request, page, previous);
        verifyCandidates(page, previous);
    }

    private static void verifySubject(ListQueryTerminalAuditsRequest request, QueryTerminalAuditPage page) {
        if (!page.hasSourceRoute() || !page.hasExecutionRoute() || !page.hasApplied()
                || !page.hasObservedAt() || !page.hasObservationExpiresAt() || !page.hasHasMore()
                || !request.getSourceRoute().equals(page.getSourceRoute())
                || !request.getExecutionRoute().equals(page.getExecutionRoute())
                || !request.getTenant().equals(page.getTenant())
                || !request.getPrincipal().equals(page.getPrincipal())
                || request.getAuthorizationRevision() == 0
                || request.getAuthorizationRevision() != page.getAuthorizationRevision()) {
            throw invalid();
        }
    }

    private static void verifyWindow(ListQueryTerminalAuditsRequest request, QueryTerminalAuditPage page) {
        if (request.getLimit() < 1 || request.getLimit() > PAGE_SIZE
                || page.getCandidatesCount() > request.getLimit()
                || page.getHasMore() && page.getCandidatesCount() != request.getLimit()
                || page.getThroughRevision() == 0
                || Long.compareUnsigned(page.getThroughRevision(), page.getApplied().getIndex()) > 0) {
            throw invalid();
        }
    }

    private static void verifyCursor(ListQueryTerminalAuditsRequest request, QueryTerminalAuditPage page,
            QueryTerminalAuditPage previous) {
        if (page.hasAfterQueryId() != (previous != null)
                || !page.getAfterQueryId().equals(request.getAfterQueryId())) {
            throw invalid();
        }
        if (previous == null) {
            if (page.getThroughRevision() != page.getApplied().getIndex()) throw invalid();
        } else if (!previous.getHasMore() || !last(previous).getQueryId().equals(page.getAfterQueryId())
                || previous.getThroughRevision() != page.getThroughRevision()
                || !MetaWireCodec.covers(previous.getApplied(), page.getApplied())) {
            throw invalid();
        }
    }

    private static void verifyCandidates(QueryTerminalAuditPage page, QueryTerminalAuditPage previous) {
        var seen = new HashSet<String>();
        if (previous != null) seen.add(last(previous).getQueryId());
        var prior = previous == null ? ByteString.EMPTY : last(previous).getOriginalIdempotencyKeySha256();
        for (var candidate : page.getCandidatesList()) {
            AnchorIdentity.requireOrdinaryExecution(candidate.getQueryId());
            var key = candidate.getOriginalIdempotencyKeySha256();
            SourceAuthorityChecks.digest(key);
            if (candidate.getPrimaryRevision() == 0
                    || Long.compareUnsigned(candidate.getPrimaryRevision(), page.getThroughRevision()) > 0
                    || candidate.getTerminalEventId().size() != 16
                    || !seen.add(candidate.getQueryId())
                    || ByteString.unsignedLexicographicalComparator().compare(prior, key) >= 0) {
                throw invalid();
            }
            prior = key;
        }
    }

    private static QueryTerminalAuditCandidate last(QueryTerminalAuditPage page) {
        return page.getCandidates(page.getCandidatesCount() - 1);
    }

    private static RuntimeException invalid() {
        return Status.DATA_LOSS.withDescription(INVALID).asRuntimeException();
    }
}
