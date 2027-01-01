package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.metastore.client.MaterializationDefinitionClient;
import org.pangrova.metastore.client.MaterializationIntervalClient;
import org.pangrova.metastore.client.MaterializationReaderClient;
import org.pangrova.metastore.client.MaterializationScheduleReader.Due;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledMaterializationRefresh;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/** One original Meta-selected occurrence and one real, charged refresh execution. */
final class MetaScheduledMaterializationRun implements ScheduledMaterializationRefresh {
    private final Due due;
    private final CoordinatorProcessFence holder;
    private final Runnable currentHolder;
    private final Instant observationExpiry;
    private final Instant executionDeadline;
    private final String statement;
    private final QuerySession session;
    private final MetaRefreshAdmission refresh = new MetaRefreshAdmission();
    private final AtomicReference<String> seed = new AtomicReference<>();
    private final AtomicReference<MaterializationReaderClient.Request> dependency = new AtomicReference<>();
    private final AtomicReference<String> submittedSubject = new AtomicReference<>();
    private final AtomicReference<MetaMaterializationIntervalRead.Admitted> interval = new AtomicReference<>();
    private final AtomicReference<MetaMaterializationOriginalFullPlan> originalFullPlan=new AtomicReference<>();

    private volatile MetaQueryJournalPublisher.ScheduledEvent accepted;

    MetaScheduledMaterializationRun(Due due, CoordinatorProcessFence holder, Runnable currentHolder,
            Instant observationExpiry, Instant executionDeadline, ExecutionTraceContextFactory traces) {
        this.due = Objects.requireNonNull(due);
        this.holder = Objects.requireNonNull(holder);
        this.currentHolder = Objects.requireNonNull(currentHolder);
        this.observationExpiry = Objects.requireNonNull(observationExpiry);
        this.executionDeadline = Objects.requireNonNull(executionDeadline);
        if (holder.getGeneration() != origin().term().holderGeneration()
                || holder.getToken() != origin().term().holderToken() || !Instant.now().isBefore(executionDeadline)) {
            throw denied();
        }
        String name = String.join(".", List.of(identifier(due.name().catalog()), identifier(due.name().schema()),
                identifier(due.name().table())));
        statement = due.dynamicTable() ? "ALTER DYNAMIC TABLE " + name + " REFRESH"
                : "REFRESH MATERIALIZED VIEW " + name;
        // Like the existing maintenance query issuer, the selected original
        // creator is the principal. An external group claim is never invented;
        // the existing refresh path independently checks the original groups.
        var user = new UserIdentity(due.principal(), Set.of(), Map.of(), Instant.now());
        session = new QuerySession(queryId(), Map.of(), user, due.tenant(), Optional.empty(), traces.capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false, OptionalLong.empty(),
                Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static String identifier(String value) {
        if (value.isBlank() || value.indexOf(0) >= 0 || value.length() > 256) throw denied();
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }

    private static SecurityException denied() {
        return new SecurityException("Scheduled materialization changed its original authority");
    }

    static Optional<MetaScheduledMaterializationRun> from(StatementExecutionContext context) {
        return context.stateMachine().scheduledMaterializationRefresh().map(MetaScheduledMaterializationRun.class::cast);
    }

    @Override public String queryId() { return due.original().queryId(); }
    @Override public String tenantId() { return due.tenant(); }
    @Override public String principal() { return due.principal(); }
    UserIdentity user() { return session.userIdentity(); }

    SourceIssuerIntentCodec.ScheduledMaterialization origin() { return due.original(); }
    SourceIssuerIntentCodec.Owner subject() { return new SourceIssuerIntentCodec.Owner(due.tenant(), due.principal()); }
    CoordinatorProcessFence holder() { return holder; }
    Instant observationExpiry() { return observationExpiry; }
    Instant executionDeadline() { return executionDeadline; }
    String rawRequest() { return QueryRequestFingerprint.request(new SubmitQueryRequest(statement, Map.of())); }
    String scopedRequestFingerprint() {
        return SourceIssuerIntentCodec.scopedRequestCommitment(subject(), origin(), rawRequest());
    }

    void requireHolder() {
        if (!Instant.now().isBefore(executionDeadline)) throw denied();
        currentHolder.run();
    }

    void requireOriginal(String queryId, String sql, QuerySession actual) {
        if (!queryId().equals(queryId) || !statement.equals(sql)
                || !session.withTraceContext(actual.traceContext()).equals(actual)) throw denied();
        requireHolder();
    }

    synchronized void bind(MetaQueryJournalPublisher.ScheduledEvent event) {
        if (accepted != null || !event.initial().owner().anchor().executionId().equals(queryId())
                || !event.initial().subject().equals(subject()) || !event.issuer().owner().equals(subject())
                || !event.admission().original().origin().equals(origin())
                || !event.admission().original().query().equals(queryId())
                || !event.request().idempotencyKeyDigest().equals(origin().key())
                || !event.request().requestFingerprint().equals(scopedRequestFingerprint())) throw denied();
        accepted = event;
    }

    MetaQueryJournalPublisher.InitialQueryEvent original(StatementExecutionContext context) {
        var event = Objects.requireNonNull(accepted, "Missing original scheduled refresh acceptance");
        var state = context.stateMachine();
        var queued = state.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
        if (!queryId().equals(context.queryId()) || !state.getSql().equals(statement)
                || !context.session().userIdentity().equals(session.userIdentity())
                || !context.session().tenantId().equals(due.tenant())
                || !state.journalGrant().equals(event.initial().owner().anchor())
                || !state.journalAcceptanceSha256(queued).equals(event.initial().acceptanceSha256())) {
            throw denied();
        }
        requireHolder();
        return event.initial();
    }

    MetaQueryJournalPublisher.InitialQueryEvent binding() {
        return Objects.requireNonNull(accepted, "Missing original scheduled refresh acceptance").initial();
    }

    MaterializationDefinitionClient.Intent refresh() {
        var value = refresh.get();
        if (value == null) throw denied();
        return value;
    }

    void bindOriginalFullPlan(MetaMaterializationOriginalFullPlan plan){
        requireHolder();
        if(!refresh().equals(plan.intent())||!originalFullPlan.compareAndSet(null,plan))throw denied();
    }

    MetaMaterializationOriginalFullPlan requireOriginalFullPlan(MaterializationDefinitionClient.Intent expected){
        requireHolder();var plan=originalFullPlan.get();
        if(plan==null||!refresh().equals(expected)||!plan.intent().equals(expected))throw denied();
        return plan;
    }

    void attestDependency(StatementExecutionContext context, CoordinatorMetaRuntime runtime,
            MaterializationReaderClient.Request reader, Instant expires, MetaCallDeadline workflow) {
        var grant = original(context);
        if (context.session().maintenanceStatementAuthority().orElse(null) != this
                || context.session().sqlSessionAdmission().isPresent()
                || !reader.owner().equals(grant.owner()) || !reader.acceptanceSha256().equals(grant.acceptanceSha256())
                || reader.scope().minimumPublicationRevision() != context.session().publicationRevision().orElseThrow()
                || !matchesDependency(due, reader) || seed.get() != null) throw denied();
        var original = MaterializationDefinitionClient.DependencySeedBinding.original(reader);
        issueSubject(runtime, original.originalSubjectSha256(), expires, workflow);
        if (!dependency.compareAndSet(null, reader)) throw denied();
    }

    static boolean matchesDependency(Due due, MaterializationReaderClient.Request reader) {
        var run = due.original();
        var write = reader.dependency().orElse(null);
        return write != null && write.epoch() > 1 && write.epoch() == Math.incrementExact(run.objectEpoch())
                && write.downstream().equals(due.name()) && write.catalogIncarnation().equals(due.catalogIncarnation())
                && write.incarnation().equals(run.incarnation())
                && reader.owner().anchor().executionId().equals(run.queryId())
                && reader.scope().tenant().equals(due.tenant()) && reader.scope().principal().equals(due.principal())
                && reader.scope().authorizationRevision() == run.authorizationRevision();
    }

    void requireDependency(MaterializationDefinitionClient.Intent intent, MaterializationReaderClient.Request reader) {
        requireHolder();
        if (reader == null || !reader.equals(dependency.get()) || intent.interval().isPresent()
                || !intent.subjectStatementSha256().equals(submittedSubject.get())) throw denied();
        MetaMaterializationSession.requireDependency(reader, intent);
    }

    /** An occurrence authorizes one subject. Incremental refresh signs the original
     * interval before acquiring its holds. The seed consumes that same subject. */
    void attestInterval(StatementExecutionContext context, CoordinatorMetaRuntime runtime,
            MaterializationIntervalClient.Request request, Instant expires, MetaCallDeadline workflow) {
        var grant = original(context);
        if (context.session().maintenanceStatementAuthority().orElse(null) != this
                || context.session().sqlSessionAdmission().isPresent()
                || !request.owner().equals(grant.owner()) || !request.acceptance().equals(grant.acceptanceSha256())
                || request.scope().minimumPublicationRevision() != context.session().publicationRevision().orElseThrow()
                || !matchesOccurrence(due, request) || seed.get() != null) throw denied();
        issueSubject(runtime, request.digest(), expires, workflow);
    }

    static boolean matchesOccurrence(Due due, MaterializationIntervalClient.Request request) {
        var run = due.original();
        return request.owner().anchor().executionId().equals(run.queryId())
                && request.scope().tenant().equals(due.tenant()) && request.scope().principal().equals(due.principal())
                && request.scope().authorizationRevision() == run.authorizationRevision()
                && request.name().equals(due.name()) && request.dynamic() == due.dynamicTable()
                && request.catalogIncarnation().equals(due.catalogIncarnation())
                && request.catalogRevision() == due.catalogRevision()
                && request.incarnation().equals(run.incarnation())
                && request.epoch() == Math.incrementExact(run.objectEpoch())
                && request.definitionRevision() == run.definitionRevision()
                && request.baseGeneration().equals(run.generation());
    }

    void bindInterval(MetaMaterializationIntervalRead.Admitted admitted) {
        requireHolder();
        var request = admitted.original().request();
        var plan = admitted.plan();
        if (!matchesOccurrence(due, request) || !request.digest().equals(submittedSubject.get())
                || request.mode() != plan.mode() || request.beforeSnapshot() != plan.before()
                || request.targetSnapshot() != plan.target() || !Objects.equals(request.grouped(), admitted.grouped())
                || !interval.compareAndSet(null, admitted)) throw denied();
    }

    void requireInterval(MaterializationDefinitionClient.Intent intent,
            MetaMaterializationIntervalRead.Admitted selected) {
        requireHolder();
        if (selected == null || interval.get() != selected || !selected.original().request().matches(intent)
                || !intent.subjectStatementSha256().equals(submittedSubject.get())
                || !intent.interval().orElseThrow().exactSdkIntervalSha256().equals(selected.plan().fingerprint())) {
            throw denied();
        }
    }

    private SourceIssuerAuthorityClient.VerifiedAdmission verifiedAdmission(SourceIssuerAuthorityClient client,
            Instant expires, MetaCallDeadline workflow) {
        requireHolder();
        workflow.limit(expires);
        var event = Objects.requireNonNull(accepted, "Missing original scheduled refresh acceptance");
        var current = client.currentIssuerActor(expires, workflow);
        if (!client.requireIssuerActor(subject(), current, workflow).equals(event.issuer())) throw denied();
        var selected = client.readAdmission(event.admission().original(), event.originalDeadline(), expires, workflow);
        if (!(selected instanceof SourceIssuerAuthorityClient.VerifiedAdmission verified)
                || !verified.admission().equals(event.admission())) throw denied();
        verified.requireLive(workflow);
        return verified;
    }

    private void issueSubject(CoordinatorMetaRuntime runtime, String digest, Instant expires, MetaCallDeadline workflow) {
        var client = runtime.sourceIssuerAuthority();
        var verified = verifiedAdmission(client, expires, workflow);
        if (!submittedSubject.compareAndSet(null, digest)) throw denied();
        var event = accepted;
        var result = client.issueSubject(event.issuer(), verified, event.admission().admittedAt(), expires,
                digest, expires, workflow);
        if (!(result instanceof SourceIssuerAuthorityClient.SubjectCommitted)) throw denied();
    }

    void attest(CoordinatorMetaRuntime runtime, MaterializationDefinitionClient.Intent intent,
            Instant expires, MetaCallDeadline workflow) {
        requireHolder();
        var event = Objects.requireNonNull(accepted, "Missing original scheduled refresh acceptance");
        if (intent.bootstrapCreateSha256().isPresent() || intent.dependency().isPresent() && intent.interval().isPresent()
                || intent.firstSnapshot().filter(first -> !first.baseGeneration().equals(origin().generation())).isPresent()
                || intent.modeChange().isPresent() || !intent.owner().equals(event.initial().owner())
                || !intent.acceptanceSha256().equals(event.initial().acceptanceSha256())
                || !intent.scope().tenant().equals(due.tenant()) || !intent.scope().principal().equals(due.principal())
                || intent.scope().authorizationRevision() != origin().authorizationRevision()
                || !intent.name().equals(due.name()) || !intent.catalogIncarnation().equals(due.catalogIncarnation())
                || intent.catalogRevision() != due.catalogRevision() || !intent.incarnation().equals(origin().incarnation())
                || intent.dynamicTable() != due.dynamicTable() || intent.epoch() != Math.incrementExact(origin().objectEpoch())) {
            throw denied();
        }
        workflow.limit(expires);
        if (intent.interval().isPresent()) {
            requireInterval(intent, interval.get());
            verifiedAdmission(runtime.sourceIssuerAuthority(), expires, workflow);
        } else if (intent.dependency().isPresent()) {
            requireDependency(intent, dependency.get());
            verifiedAdmission(runtime.sourceIssuerAuthority(), expires, workflow);
        } else if (interval.get() != null || dependency.get() != null) {
            throw denied();
        }
        if (intent.operation() instanceof MaterializationDefinitionClient.Seed) {
            if (!seed.compareAndSet(null, intent.statementSha256())) throw denied();
            if (intent.interval().isEmpty() && intent.dependency().isEmpty()) issueSubject(runtime, intent.statementSha256(), expires, workflow);
        } else if (intent.operation() instanceof MaterializationDefinitionClient.Refresh) {
            refresh.freeze(intent, () -> {
                if (!intent.statementSha256().equals(seed.get())) throw denied();
                requireHolder();
                var result = runtime.materializationAuthority().freeze(intent, expires, workflow);
                workflow.requireLive();
                return result;
            });
        } else {
            throw denied();
        }
    }

    SourceIssuerIntentCodec.Issuer attestWriteQuality(CoordinatorMetaRuntime runtime,
            org.pangrova.metastore.client.WriteQualityRules.Original gate, Instant expires, MetaCallDeadline workflow) {
        requireHolder();
        refresh().requireWriteTarget(gate);
        verifiedAdmission(runtime.sourceIssuerAuthority(), expires, workflow);
        return accepted.issuer();
    }

    void submit(QueryManager queries) {
        requireHolder();
        queries.submitScheduledMaterializationQuery(queryId(), statement, session, this);
    }
}
