package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ListQueryTerminalAuditsRequest;
import org.pangrova.protocol.meta.v1.QueryTerminalAuditCandidate;
import org.pangrova.protocol.meta.v1.QueryTerminalAuditPage;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRoute;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryTerminalAuditPagesTest {
    private static final ReadRoute ROUTE = ReadRoute.getDefaultInstance();
    private static final ListQueryTerminalAuditsRequest FIRST = ListQueryTerminalAuditsRequest.newBuilder()
            .setSourceRoute(ROUTE).setExecutionRoute(ROUTE).setPrincipal("alice").setTenant("tenant")
            .setAuthorizationRevision(8).setLimit(1).build();
    private static final RaftLogId CUT = RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(10).build();
    private static final QueryTerminalAuditPage PAGE = QueryTerminalAuditPage.newBuilder().setSourceRoute(ROUTE)
            .setExecutionRoute(ROUTE).setPrincipal("alice").setTenant("tenant").setAuthorizationRevision(8)
            .setApplied(CUT).setThroughRevision(10).setObservedAt(AnchorInstant.getDefaultInstance())
            .setObservationExpiresAt(AnchorInstant.getDefaultInstance()).setHasMore(true)
            .addCandidates(row("query-1", 127)).build();

    @Test
    void continuationMustKeepTheOriginalCutAndAdvanceTheUnsignedIndex() {
        QueryTerminalAuditPages.verify(FIRST, PAGE, null);
        var next = FIRST.toBuilder().setThroughRevision(10).setAfterQueryId("query-1").build();
        var valid = PAGE.toBuilder().setApplied(CUT.toBuilder().setIndex(11)).setHasMore(false)
                .setAfterQueryId("query-1").setCandidates(0, row("query-2", 128)).build();
        QueryTerminalAuditPages.verify(next, valid, PAGE);
        reject(next, valid.toBuilder().setThroughRevision(11), PAGE);
        reject(next, valid.toBuilder().setAfterQueryId("query-2"), PAGE);
        reject(next, valid.toBuilder().setCandidates(0, row("query-1", 129)), PAGE);
        reject(next, valid.toBuilder().setCandidates(0, row("query-2", 126)), PAGE);
        reject(next, valid.toBuilder().setCandidates(0, row("query-2", 127)), PAGE);
        reject(next, valid.toBuilder().setCandidates(0, row("query-2", 128).toBuilder().setPrimaryRevision(11)), PAGE);
    }

    @Test
    void rejectsForeignScopeStaleAuthorizationAndMalformedPageBounds() {
        reject(FIRST, PAGE.toBuilder().setTenant("other"), null);
        reject(FIRST, PAGE.toBuilder().setPrincipal("bob"), null);
        reject(FIRST, PAGE.toBuilder().setAuthorizationRevision(7), null);
        reject(FIRST, PAGE.toBuilder().clearHasMore(), null);
        reject(FIRST, PAGE.toBuilder().clearCandidates(), null);
        reject(FIRST, PAGE.toBuilder().addCandidates(row("query-2", 128)), null);
        reject(FIRST, PAGE.toBuilder().setThroughRevision(9), null);
    }

    private static void reject(ListQueryTerminalAuditsRequest request, QueryTerminalAuditPage.Builder page,
            QueryTerminalAuditPage previous) {
        assertThatThrownBy(() -> QueryTerminalAuditPages.verify(request, page.build(), previous))
                .isInstanceOf(StatusRuntimeException.class);
    }

    private static QueryTerminalAuditCandidate row(String id, int key) {
        byte[] digest = new byte[32];
        digest[0] = (byte) key;
        return QueryTerminalAuditCandidate.newBuilder().setQueryId(id)
                .setOriginalIdempotencyKeySha256(ByteString.copyFrom(digest)).setPrimaryRevision(8)
                .setTerminalEventId(ByteString.copyFrom(digest, 0, 16)).build();
    }
}
