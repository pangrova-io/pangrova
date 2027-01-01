package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.file.importing.StageImportWriteAdmission;
import org.pangrova.query.profiling.OperatorStatsSource;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;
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
import org.pangrova.query.api.session.BranchSelection;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.query.lifecycle.TenantAdmissionPort.VerifiedTenant;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.lifecycle.QueryTerminalCleanup;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Authenticated HTTP and session queries publish their initial and terminal facts to the same authority. */
final class MetaQueryJournalLifecycle implements QueryJournalLifecyclePort, QueryJournalLifecyclePort.JoinedReadJournal {
    record Authority(MetaQueryJournalPublisher publisher,
            Function<String, Optional<ExecutionAnchor>> currentGrant, AuthenticationManager authentication,
            BiPredicate<ExecutionAnchor, Instant> reserveCoordinatorStatement,
            Consumer<ExecutionAnchor> recordCoordinatorExit, Supplier<StageImportWriteAdmission> stages) {
        Authority(MetaQueryJournalPublisher publisher,
                Function<String, Optional<ExecutionAnchor>> currentGrant, AuthenticationManager authentication,
                BiPredicate<ExecutionAnchor, Instant> reserveCoordinatorStatement,
                Consumer<ExecutionAnchor> recordCoordinatorExit) {
            this(publisher, currentGrant, authentication, reserveCoordinatorStatement, recordCoordinatorExit,
                    () -> { throw new SecurityException("Stage write admission is unavailable"); });
        }

        Authority withStages(Supplier<StageImportWriteAdmission> selected) {
            return new Authority(publisher, currentGrant, authentication, reserveCoordinatorStatement,
                    recordCoordinatorExit, Objects.requireNonNull(selected));
        }

        Authority {
            Objects.requireNonNull(reserveCoordinatorStatement, "reserveCoordinatorStatement");
            Objects.requireNonNull(recordCoordinatorExit, "recordCoordinatorExit");
            Objects.requireNonNull(publisher, "publisher");
            Objects.requireNonNull(authentication, "authentication");
            Objects.requireNonNull(currentGrant, "currentGrant");
        }

        MetaQueryJournalLifecycle open(QueryJournalLifecyclePort local, OperatorStatsSource stats) {
            return open(local, stats, null);
        }

        MetaQueryJournalLifecycle open(QueryJournalLifecyclePort local, OperatorStatsSource stats,
                MetaReadCheckpoints checkpoints) {
            return new MetaQueryJournalLifecycle(local, this, stats, checkpoints);
        }
    }

    private final Function<String, Optional<ExecutionAnchor>> currentGrant;
    private final QueryJournalLifecyclePort local;
    private final AuthenticationManager authentication;
    private final MetaQueryJournalPublisher accepted;

    private final BiPredicate<ExecutionAnchor, Instant> reserveStatement;
    private final Consumer<ExecutionAnchor> recordExit;

    private final MetaReadCheckpoints checkpoints;
    private final OperatorStatsSource stats;
    private final Supplier<StageImportWriteAdmission> stages;

    private MetaQueryJournalLifecycle(QueryJournalLifecyclePort local, Authority authority, OperatorStatsSource stats,
            MetaReadCheckpoints checkpoints) {
        this.checkpoints = checkpoints;
        this.stats = stats;
        this.stages = authority.stages();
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
        if (session.stageImportWrite().isPresent()) {
            requireGrant(queryId, state, anchor);
            return acceptStage(sql, session, state, request, retentionMs, anchor);
        }
        return local.accept(queryId, sql, session, state, request, retentionMs, anchor);
    }

    private QueryAcceptanceAdmission acceptStage(String sql, QuerySession session, QueryStateMachine state,
            QueryAcceptanceRequest request, long retentionMs, ExecutionAnchor anchor) {
        if (!session.queryId().equals(anchor.executionId()) || !sql.equals(state.getSql())) {
            throw new SecurityException("Stage query does not own this child");
        }
        var authority = stages.get();
        Runnable current = () -> authority.requireOriginal(session, sql, request);
        current.run();
        var subject = new SourceIssuerIntentCodec.Owner(session.tenantId(), request.principal());
        var scoped = MetaQueryJournalPublisher.stageRequest(subject, request);
        var previous = accepted.retainedOrdinary(subject, scoped);
        if (previous.isPresent()) {
            current.run();
            if (!session.queryId().equals(previous.orElseThrow().receipt().queryId())) {
                throw new SecurityException("Stage key belongs to another execution");
            }
            return new QueryAcceptanceAdmission(false, previous.orElseThrow());
        }
        var receipt = QueryAcceptance.pending(scoped, session.queryId(), retentionMs);
        var initial = accepted.publishOrdinary(subject, request.requestFingerprint(), scoped, anchor,
                retentionMs, current);
        bind(state, initial, scoped, receipt);
        return new QueryAcceptanceAdmission(true, receipt);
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
        var admission = new Foreground(session, original, binding, scoped, subject, recoverable);
        admission.requireIssued();
        return admission;
    }

    /** Bound to the original parsed request, including the temporary query ID on a retry. */
    private final class Foreground implements OrdinaryAdmission {
        private final boolean recoverable;
        private final QuerySession session;
        private final ForegroundAuthenticationProof proof;
        private final ForegroundQueryAdmission binding;
        private final QueryAcceptanceRequest scoped;
        private final SourceIssuerIntentCodec.Owner subject;

        private Foreground(QuerySession session, ForegroundAuthenticationProof proof,
                ForegroundQueryAdmission binding, QueryAcceptanceRequest scoped,
                SourceIssuerIntentCodec.Owner subject, boolean recoverable) {
            this.recoverable = recoverable;
            this.session = session;
            this.proof = proof;
            this.binding = binding;
            this.scoped = scoped;
            this.subject = subject;
        }

        private void requireIssued() {
            requireForeground(session, proof, binding);
        }

        @Override public QueryAcceptanceRequest request() {
            return scoped;
        }

        @Override public Optional<String> verifiedTenantId() {
            return Optional.of(binding.tenant());
        }

        @Override public Optional<QueryAcceptance> retained() {
            return retained(this::requireIssued);
        }

        private Optional<QueryAcceptance> retained(Runnable current) {
            current.run();
            var retained = accepted.retainedOrdinary(subject, scoped, record -> {
                if (!recoverable || checkpoints == null) return false;
                current.run();
                return checkpoints.adoptOriginal(record, scoped);
            });
            current.run();
            return retained;
        }

        @Override public QueryAcceptanceAdmission accept(QueryStateMachine state, ExecutionAnchor anchor,
                long retentionMs, Optional<VerifiedTenant> tenant) {
            return publish(state, anchor, retentionMs, tenant, null);
        }

        @Override public QueryAcceptanceAdmission acceptFile(QueryStateMachine state, ExecutionAnchor anchor,
                long retentionMs, Optional<VerifiedTenant> tenant, QuerySession.RetainedFileAuthority authority) {
            if (!(authority instanceof MetaRetainedFileAdmission file) || scoped.explicitKey()) {
                throw new SecurityException("Missing original retained FILE admission");
            }
            return publish(state, anchor, retentionMs, tenant, file);
        }

        private QueryAcceptanceAdmission publish(QueryStateMachine state, ExecutionAnchor anchor,
                long retentionMs, Optional<VerifiedTenant> tenant, MetaRetainedFileAdmission file) {
            String id = session.queryId();
            requireGrant(id, state, anchor);
            var current = admissionGuard(session, proof, binding, tenant.orElseThrow(
                    () -> new SecurityException("Missing foreground tenant admission")));
            var previous = retained(current);
            if (previous.isPresent()) return new QueryAcceptanceAdmission(false, previous.orElseThrow());
            var receipt = QueryAcceptance.pending(scoped, id, retentionMs);
            var originalDeadline = recoverable && scoped.explicitKey() && checkpoints != null
                    ? checkpoints.recoveryTimeout().flatMap(timeout -> MetaReadAdmission.originalReadDeadline(
                            state.getSql(), binding.request().rawSha256(), state.getCreatedAt(), timeout, retentionMs))
                    : Optional.<Instant>empty();
            if (file != null) file.verifyForeground(proof, current);
            var published = accepted.publishForeground(subject, binding.request().rawSha256(), scoped, anchor,
                    retentionMs, current, originalDeadline);
            var initial = published.initial();
            bind(state, initial, scoped, receipt);
            if (file != null) file.bind(published, current);
            if (originalDeadline.isPresent()) {
                var event = initial.eventId();
                state.bindLiveReadCheckpointPermit(new QueryStateMachine.LiveReadCheckpointPermit(event,
                        bytes -> checkpoints.freezeLiveReadCheckpoint(anchor, event, bytes),
                        (stage, epoch, registration, publication) -> checkpoints.recordOriginalShuffle(
                                anchor, event, stage, epoch, registration, publication)));
            }
            return new QueryAcceptanceAdmission(true, receipt);
        }
    }

    private Runnable admissionGuard(QuerySession session, ForegroundAuthenticationProof proof,
            ForegroundQueryAdmission binding, VerifiedTenant tenant) {
        if (!tenant.tenantId().equals(binding.tenant())) {
            throw new SecurityException("Foreground tenant differs from the original admission");
        }
        return new AdmissionGuard(() -> requireForeground(session, proof, binding), tenant);
    }

    /** Keep the immutable request proof distinct from the short-lived membership observation. */
    record AdmissionGuard(Runnable identity, VerifiedTenant tenant) implements Runnable {
        @Override
        public void run() {
            identity.run();
            tenant.requireCurrent();
        }

        Runnable forPublication(MetaTenantMembership.Selection current) {
            if (!tenant.tenantId().equals(current.active().tenant())) {
                throw new SecurityException("Write membership differs from the original tenant");
            }
            return () -> {
                identity.run();
                current.requireCurrent().run();
            };
        }
    }

    private void requireForeground(QuerySession session, ForegroundAuthenticationProof proof,
            ForegroundQueryAdmission binding) {
        var authenticated = authentication.requireIssuedForegroundProof(proof, binding);
        String claim = authenticated.attributes().get("tenant_id");
        if (!authenticated.equals(session.userIdentity()) || !binding.tenant().equals(session.tenantId())
                || !binding.request().queryId().equals(session.queryId())
                || claim != null && !claim.equals(session.tenantId())) {
            throw new SecurityException("Foreground identity differs from the authenticated request");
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
            ExecutionAnchor anchor, VerifiedTenant tenant) {
        requireGrant(queryId, state, anchor);
        var admission = session.sqlSessionAdmission().orElseThrow();
        var current = admissionGuard(session, admission.foregroundProof().orElseThrow(
                () -> new SecurityException("Missing SQL session foreground proof")),
                admission.foregroundBinding(), tenant);
        current.run();
        var meta = accepted.accept(queryId, originalSql, session, request, retentionMs, anchor, current);
        return bindAccepted(queryId, meta, receipt -> {
            var binding = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
            bind(state, binding, request, receipt);
        });
    }

    /** A replay has no ownership of the candidate state or its frozen START fact. */
    static QueryAcceptanceAdmission bindAccepted(String candidate, QueryAcceptanceAdmission result,
            java.util.function.Consumer<QueryAcceptance> bind) {
        if (!result.newExecution()) return result;
        var accepted = result.acceptance();
        if (!candidate.equals(accepted.receipt().queryId())) {
            throw new IllegalStateException("Meta returned a different owner for a new admission");
        }
        bind.accept(accepted);
        return result;
    }

    private void bind(QueryStateMachine state, InitialQueryEvent binding,
            QueryAcceptanceRequest request, QueryAcceptance receipt) {
        bind(state, binding, request, receipt, Optional.empty());
    }

    private void bind(QueryStateMachine state, InitialQueryEvent binding, QueryAcceptanceRequest request,
            QueryAcceptance receipt, Optional<MetaScheduledQualityRun> run) {
        bind(state, binding, request, receipt, run, Optional.empty());
    }

    private void bind(QueryStateMachine state, InitialQueryEvent binding, QueryAcceptanceRequest request,
            QueryAcceptance receipt, Optional<MetaScheduledQualityRun> run,
            Optional<MetaScheduledMaterializationRun> materialization) {
        var anchor = binding.owner().anchor();
        var event = new JournalEventContext(binding.eventId(), binding.timestampMillis(), anchor.ownerId());
        var admission = new QueryStateEvent(event, anchor.executionId(), state.getSql(), null,
                QueryState.QUEUED.name(), state.lineageStart(), receipt);
        state.bindJournalPublisher(admission, grant -> reserveStatement.test(grant, binding.admissionExpiry()),
                new JournalTerminal(binding, request, state, run, materialization), recordExit);
    }

    /** Per-query publication state lives exactly as long as its state machine.
     * A cleanup retry can resolve an uncertain write but cannot re-enter START. */
    private final class JournalTerminal implements QueryStateMachine.TerminalPublisher {
        private final InitialQueryEvent binding;
        private final QueryAcceptanceRequest request;
        private final ReservationAttempt attempt = new ReservationAttempt();
        private volatile boolean committed;

        private final QueryStateMachine owner;

        private final Optional<MetaScheduledQualityRun> run;
        private final Optional<MetaScheduledMaterializationRun> materialization;

        @Override
        public Optional<ScheduledQualityRead> scheduledQualityRead() {
            return run.map(value -> value);
        }

        @Override public Optional<ScheduledMaterializationRefresh> scheduledMaterializationRefresh() {
            return materialization.map(value -> value);
        }

        private JournalTerminal(InitialQueryEvent binding, QueryAcceptanceRequest request,
                QueryStateMachine owner, Optional<MetaScheduledQualityRun> run,
                Optional<MetaScheduledMaterializationRun> materialization) {
            this.run = run;
            this.materialization = materialization;
            this.owner = owner;
            this.binding = binding;
            this.request = request;
        }

        @Override
        public String acceptanceSha256() {
            return binding.acceptanceSha256();
        }

        @Override
        public void requireBranchCapacity(BranchSelection selection) {
            MetaQueryReceiptFrame.requireBranchCapacity(binding.owner(), selection, binding.maximumEventBytes());
        }

        @Override
        public void accept(QueryStateEvent event) {
            if (committed) return;
            var state = TerminalState.valueOf(event.state());
            var id = event.context().eventId();
            long timestamp = event.context().timestampMs();
            var audit = MetaQueryAudit.capture(owner.freezeTerminalAudit(event.queryId(), stats),
                    binding.subject(), owner.lineageStart(), event);
            if (attempt.dispatched()) {
                accepted.confirmTerminal(binding, request, state, id, timestamp, event.terminalOutcome(), audit);
            } else {
                var grant = currentGrant.apply(event.queryId()).orElseThrow(
                        () -> new IllegalStateException("Journal terminal requires the live original grant"));
                accepted.terminal(binding, grant, state, id, timestamp, event.terminalOutcome(), audit, attempt);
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

    @Override public void queuedScheduledQuality(String queryId, String originalSql, QuerySession session,
            QueryStateMachine state, ExecutionAnchor anchor, ScheduledQualityRead read) {
        requireGrant(queryId, state, anchor);
        requireOrdinary(session);
        if (!session.tenantId().equals(state.getTenantId())) {
            throw new SecurityException("Scheduled query tenant differs from its execution");
        }
        var run = Optional.of(read).filter(MetaScheduledQualityRun.class::isInstance)
                .map(MetaScheduledQualityRun.class::cast);
        String raw = run.map(r -> r.original(queryId, originalSql, session)).orElseGet(() ->
                org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner
                        .requireScheduledRead(read, queryId, originalSql, session));
        var event = accepted.publishScheduled(session, raw, anchor, read.term(), run);
        run.ifPresent(r -> r.bind(event));
        bind(state, event.initial(), event.request(),
                QueryAcceptance.pending(event.request(), queryId, QueryAcceptance.DEFAULT_RETENTION_MS), run);
    }

    @Override public void queuedScheduledMaterialization(String queryId, String originalSql, QuerySession session,
            QueryStateMachine state, ExecutionAnchor anchor, ScheduledMaterializationRefresh refresh) {
        requireGrant(queryId, state, anchor);
        requireOrdinary(session);
        if (!(refresh instanceof MetaScheduledMaterializationRun run)
                || !session.tenantId().equals(state.getTenantId())) {
            throw new SecurityException("Missing original materialization maintenance occurrence");
        }
        run.requireOriginal(queryId, originalSql, session);
        var event = accepted.publishMaterialization(run, anchor);
        run.bind(event);
        bind(state, event.initial(), event.request(),
                QueryAcceptance.pending(event.request(), queryId, QueryAcceptance.DEFAULT_RETENTION_MS),
                Optional.empty(), Optional.of(run));
    }

    @Override public Optional<QueryAcceptance> findAcceptance(String principal, String idempotencyKeyDigest) {
        return local.findAcceptance(principal, idempotencyKeyDigest);
    }

    @Override public Optional<QueryAcceptance> findSessionAcceptance(SqlSessionAdmission.Request original,
            QuerySession session, QueryAcceptanceRequest request, String sql) {
        var proof = original.foregroundProof().orElseThrow(
                () -> new SecurityException("Missing SQL session foreground proof"));
        var binding = original.foregroundBinding();
        requireForeground(session, proof, binding);
        String raw = QueryRequestFingerprint.request(new SubmitQueryRequest(sql, original.query().sessionProperties()));
        if (!raw.equals(binding.request().rawSha256())
                || !binding.request().principal().equals(request.principal())
                || !binding.scopedSha256().equals(request.requestFingerprint())
                || session.sqlSessionAdmission().filter(frozen -> !frozen.foregroundBinding().equals(binding))
                        .isPresent()) {
            throw new SecurityException("Retained SQL session differs from its original foreground request");
        }
        var retained = accepted.replayRetained(session, request, sql);
        requireForeground(session, proof, binding);
        return retained;
    }

    @Override public void purgeExpiredAcceptances() {
        local.purgeExpiredAcceptances();
    }

    @Override
    public void bindJoinedTerminal(QueryStateMachine owner, QueryAcceptanceRequest request, String tenant) {
        if (checkpoints == null || !request.explicitKey() || !tenant.equals(owner.getTenantId())) {
            throw new IllegalStateException("Missing original read authority");
        }
        var subject = new SourceIssuerIntentCodec.Owner(tenant, request.principal());
        var attempt = new ReservationAttempt();
        var claim = Objects.requireNonNull(owner.journalGrant());
        String commitment = accepted.joinedCommitment(claim, request, subject, checkpoints.select(claim).event());
        owner.bindJoinedTerminal(commitment, event -> {
            var grant = currentGrant.apply(event.queryId()).orElseThrow();
            if (!MetaExecutionGrants.sameOrRenewed(claim, grant)) {
                throw new IllegalStateException("Original result successor changed before terminal publication");
            }
            var audit = MetaQueryAudit.capture(owner.freezeTerminalAudit(event.queryId(), stats),
                    subject, owner.lineageStart(), event);
            var admission = checkpoints.sealJoinedResult(grant, tenant, request,
                    QueryState.FINISHED.name().equals(event.state()));
            accepted.joinedTerminal(grant, request, subject, admission, event, audit, attempt);
        });
    }

    @Override public void terminal(QueryTerminalCleanup.Context context) {
        local.terminal(context);
    }

    @Override public Optional<QueryState> lookup(String queryId) {
        return local.lookup(queryId);
    }

    @Override public Optional<QueryState> lookupForPrincipal(String queryId, String principal, String tenantClaim) {
        return accepted.history(queryId, principal, tenantClaim);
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

    @Override public void observeTaskTerminal(TaskStateEvent event) {
        local.observeTaskTerminal(event);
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
        return lookupForPrincipal(queryId, principal, null).map(QueryState::name);
    }

    @Override public Optional<ReceiptRecovery> recoverReceipt(String queryId, String principal, String ticket) {
        return recoverReceipt(queryId, principal, ticket, null);
    }

    @Override public Optional<ReceiptRecovery> recoverReceipt(String queryId, String principal, String ticket,
            String tenantClaim) {
        return accepted.recoverReceipt(queryId, principal, tenantClaim, ticket);
    }
}
