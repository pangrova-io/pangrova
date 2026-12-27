package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.ReservationAttempt;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalState;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundQueryAdmission;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundQueryRequest;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.server.coordinator.bootstrap.MetaQueryJournalPublisher.InitialQueryEvent;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.lifecycle.QueryTerminalCleanup;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/** Authenticated HTTP and session queries publish their initial and terminal facts to the same authority. */
final class MetaQueryJournalLifecycle implements QueryJournalLifecyclePort {
    record Authority(MetaQueryJournalPublisher publisher,
            Function<String, Optional<ExecutionAnchor>> currentGrant, AuthenticationManager authentication,
            BiPredicate<ExecutionAnchor, Instant> reserveCoordinatorStatement,
            Consumer<ExecutionAnchor> recordCoordinatorExit) {
        Authority {
            Objects.requireNonNull(reserveCoordinatorStatement, "reserveCoordinatorStatement");
            Objects.requireNonNull(recordCoordinatorExit, "recordCoordinatorExit");
            Objects.requireNonNull(publisher, "publisher");
            Objects.requireNonNull(authentication, "authentication");
            Objects.requireNonNull(currentGrant, "currentGrant");
        }

        MetaQueryJournalLifecycle open(QueryJournalLifecyclePort local) {
            return new MetaQueryJournalLifecycle(local, this);
        }
    }

    private final Function<String, Optional<ExecutionAnchor>> currentGrant;
    private final QueryJournalLifecyclePort local;
    private final AuthenticationManager authentication;
    private final MetaQueryJournalPublisher accepted;

    private final BiPredicate<ExecutionAnchor, Instant> reserveStatement;
    private final Consumer<ExecutionAnchor> recordExit;

    private MetaQueryJournalLifecycle(QueryJournalLifecyclePort local, Authority authority) {
        this.currentGrant = authority.currentGrant();
        this.local = Objects.requireNonNull(local, "local");
        this.authentication = authority.authentication();
        this.accepted = authority.publisher();
        this.reserveStatement = authority.reserveCoordinatorStatement();
        this.recordExit = authority.recordCoordinatorExit();
    }

    @Override
    public QueryAcceptanceAdmission accept(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor) {
        requireOrdinary(session);
        return local.accept(queryId, sql, session, state, request, retentionMs, anchor);
    }

    @Override
    public QueryAcceptanceAdmission acceptRecoverableRead(String queryId, String sql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor) {
        requireOrdinary(session);
        return local.acceptRecoverableRead(queryId, sql, session, state, request, retentionMs, anchor);
    }

    private static void requireOrdinary(QuerySession session) {
        if (session.sqlSessionAdmission().isPresent()) {
            throw new IllegalArgumentException("Selected SQL session requires original query acceptance");
        }
    }

    @Override
    public OrdinaryAdmission prepareOrdinary(QuerySession session, QueryAcceptanceRequest request,
            Optional<ForegroundAuthenticationProof> proof, boolean recoverable) {
        requireOrdinary(session);
        if (session.userIdentity() == null || !request.principal().equals(session.userIdentity().principal())) {
            throw new SecurityException("Foreground request requires its authenticated principal");
        }
        var original = proof.orElseThrow(() -> new SecurityException("Missing foreground authentication proof"));
        var subject = new SourceIssuerIntentCodec.Owner(session.tenantId(), request.principal());
        String fingerprint = SourceIssuerIntentCodec.scopedRequestCommitment(
                subject, new SourceIssuerIntentCodec.Ordinary(), request.requestFingerprint());
        var parsed = new ForegroundQueryRequest(session.queryId(), request.principal(),
                Optional.empty(), request.requestFingerprint());
        var binding = new ForegroundQueryAdmission(parsed, session.tenantId(), fingerprint);
        original.bindAdmission(binding);
        var scoped = new QueryAcceptanceRequest(request.principal(), request.idempotencyKeyDigest(),
                fingerprint, request.ownerEndpoint(), request.explicitKey());
        var admission = new Foreground(session, original, binding, scoped, subject);
        admission.requireIssued();
        return admission;
    }

    /** Bound to the original parsed request, including the temporary query ID on a retry. */
    private final class Foreground implements OrdinaryAdmission {
        private final QuerySession session;
        private final ForegroundAuthenticationProof proof;
        private final ForegroundQueryAdmission binding;
        private final QueryAcceptanceRequest scoped;
        private final SourceIssuerIntentCodec.Owner subject;

        private Foreground(QuerySession session, ForegroundAuthenticationProof proof,
                ForegroundQueryAdmission binding, QueryAcceptanceRequest scoped,
                SourceIssuerIntentCodec.Owner subject) {
            this.session = session;
            this.proof = proof;
            this.binding = binding;
            this.scoped = scoped;
            this.subject = subject;
        }

        private void requireIssued() {
            var authenticated = authentication.requireIssuedForegroundProof(proof, binding);
            if (!authenticated.equals(session.userIdentity())) {
                throw new SecurityException("Foreground identity differs from the authenticated request");
            }
        }

        @Override public QueryAcceptanceRequest request() {
            return scoped;
        }

        @Override public Optional<QueryAcceptance> retained() {
            requireIssued();
            return accepted.retainedOrdinary(subject, scoped);
        }

        @Override public QueryAcceptanceAdmission accept(QueryStateMachine state, ExecutionAnchor anchor,
                long retentionMs) {
            String id = session.queryId();
            requireGrant(id, state, anchor);
            var previous = retained();
            if (previous.isPresent()) return new QueryAcceptanceAdmission(false, previous.orElseThrow());
            requireIssued();
            var receipt = QueryAcceptance.pending(scoped, id, retentionMs);
            var initial = accepted.publishOrdinary(subject, binding.request().rawSha256(), scoped, anchor, retentionMs);
            bind(state, initial, scoped, receipt);
            return new QueryAcceptanceAdmission(true, receipt);
        }
    }

    private static void requireGrant(String queryId, QueryStateMachine state, ExecutionAnchor anchor) {
        if (anchor == null || !anchor.equals(state.journalGrant()) || !anchor.executionId().equals(queryId)
                || state.hasJournalOwnership()) {
            throw new IllegalStateException("Admission requires the original execution grant");
        }
    }

    @Override
    public QueryAcceptanceAdmission acceptSession(String queryId, String originalSql, QuerySession session,
            QueryStateMachine state, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor) {
        requireGrant(queryId, state, anchor);
        var meta = accepted.accept(queryId, originalSql, session, request, retentionMs, anchor);
        if (!meta.newExecution()) {
            return meta;
        }
        var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(session.sqlSessionAdmission().orElseThrow());
        bind(state, binding, request, meta.acceptance());
        return meta;
    }

    private void bind(QueryStateMachine state, InitialQueryEvent binding,
            QueryAcceptanceRequest request, QueryAcceptance receipt) {
        var anchor = binding.owner().anchor();
        var event = new JournalEventContext(binding.eventId(), binding.timestampMillis(), anchor.ownerId());
        var admission = new QueryStateEvent(event, anchor.executionId(), state.getSql(), null,
                QueryState.QUEUED.name(), state.lineageStart(), receipt);
        state.bindJournalPublisher(admission, grant -> reserveStatement.test(grant, binding.admissionExpiry()),
                new JournalTerminal(binding, request), recordExit);
    }

    /** Per-query publication state lives exactly as long as its state machine.
     * A cleanup retry can resolve an uncertain write but cannot re-enter START. */
    private final class JournalTerminal implements Consumer<QueryStateEvent> {
        private final InitialQueryEvent binding;
        private final QueryAcceptanceRequest request;
        private final ReservationAttempt attempt = new ReservationAttempt();
        private volatile boolean committed;

        private JournalTerminal(InitialQueryEvent binding,
                QueryAcceptanceRequest request) {
            this.binding = binding;
            this.request = request;
        }

        @Override
        public void accept(QueryStateEvent event) {
            if (committed) return;
            var state = TerminalState.valueOf(event.state());
            var id = event.context().eventId();
            long timestamp = event.context().timestampMs();
            if (attempt.dispatched()) {
                accepted.confirmTerminal(binding, request, state, id, timestamp);
            } else {
                var grant = currentGrant.apply(event.queryId()).orElseThrow(
                        () -> new IllegalStateException("Journal terminal requires the live original grant"));
                accepted.terminal(binding.owner(), grant, state, id, timestamp, binding.acceptanceSha256(), attempt);
            }
            committed = true;
        }
    }

    @Override public boolean reserveCoordinatorStatement(QueryStateMachine state) {
        return state.reserveJournalStatement();
    }

    @Override public void queued(String queryId, String sql, QuerySession session, QueryStateMachine state,
            ExecutionAnchor anchor) {
        local.queued(queryId, sql, session, state, anchor);
    }

    @Override public void queuedScheduledQuality(String queryId, String sql, QuerySession session,
            QueryStateMachine state, ExecutionAnchor anchor, ScheduledQualityTerm term) {
        local.queuedScheduledQuality(queryId, sql, session, state, anchor, term);
    }

    @Override public Optional<QueryAcceptance> findAcceptance(String principal, String idempotencyKeyDigest) {
        return local.findAcceptance(principal, idempotencyKeyDigest);
    }

    @Override public Optional<QueryAcceptance> findAcceptance(QuerySession session,
            QueryAcceptanceRequest request, String sql) {
        return accepted.replayRetained(session, request, sql);
    }

    @Override public void purgeExpiredAcceptances() {
        local.purgeExpiredAcceptances();
    }

    @Override public void terminal(QueryTerminalCleanup.Context context) {
        local.terminal(context);
    }

    @Override public Optional<QueryState> lookup(String queryId) {
        return local.lookup(queryId);
    }

    @Override public Optional<QueryState> lookupForPrincipal(String queryId, String principal) {
        return local.lookupForPrincipal(queryId, principal);
    }

    @Override public void setOwner(String owner) {
        local.setOwner(owner);
    }

    @Override public Optional<Predicate<ExecutionAnchor>> durableRetirement() {
        return local.durableRetirement();
    }

    @Override public void purgeLocal(String queryId, QueryStateMachine state) {
        local.purgeLocal(queryId, state);
    }

    @Override public boolean hasLatestEvent(String queryId) {
        return local.hasLatestEvent(queryId);
    }

    @Override public void appendQueryEvent(QueryStateEvent event) {
        local.appendQueryEvent(event);
    }

    @Override public void appendQueryEventSync(QueryStateEvent event) {
        local.appendQueryEventSync(event);
    }

    @Override public void appendTaskEvent(TaskStateEvent event) {
        local.appendTaskEvent(event);
    }

    @Override public void appendTaskEventSync(TaskStateEvent event) {
        local.appendTaskEventSync(event);
    }

    @Override public void purgeQuery(String queryId) {
        local.purgeQuery(queryId);
    }

    @Override public void close() {
        local.close();
    }

    @Override public boolean isDrained() {
        return local.isDrained();
    }

    @Override public Optional<QueryStateEvent> latestQueryEvent(String queryId) {
        return local.latestQueryEvent(queryId);
    }

    @Override public Optional<String> latestQueryStateForPrincipal(String queryId, String principal) {
        return local.latestQueryStateForPrincipal(queryId, principal);
    }

    @Override public Optional<ReceiptRecovery> recoverReceipt(String queryId, String principal, String ticket) {
        return local.recoverReceipt(queryId, principal, ticket);
    }
}
