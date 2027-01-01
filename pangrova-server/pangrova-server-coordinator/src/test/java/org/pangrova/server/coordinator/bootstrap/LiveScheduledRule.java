package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.governance.api.quality.DataQualityRule;
import org.pangrova.metastore.client.CoordinatorMembershipSession;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetadataWriteRequest;
import org.pangrova.metastore.client.QualityRuleAuthorityClient;
import org.pangrova.metastore.client.QueryJournalAuthorityClient;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalState;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.auth.oauth2.OAuth2Authenticator;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Seed the scheduler via the SDK, keeping the QUERY host's scheduled-SQL rejection intact. */
public final class LiveScheduledRule {
    private static final Duration LIMIT = Duration.ofSeconds(5);
    private final CoordinatorMembershipSession member;
    private final MetaExecutionAnchorStore anchors;
    private final MetaQueryJournalPublisher journal;
    private final MetaQueryJournalPublisher.Authorities authorities;
    private final SelectedMetaScope metadata;
    private final MetaSqlSessionStore sessions;

    public LiveScheduledRule(SelectedMetaScope registry, SelectedMetaScope catalog, SelectedMetaScope execution,
            CoordinatorMembershipSession member, MetaClient issuer, MetaClient provider,
            ObjectLocation location, ObjectStoreAccessorProvider access) {
        this.member = member;
        var fence = member.expectedPrivatePeerFence();
        var identity = fence.getIdentity();
        var owners = execution.executionOwner(fence, 8);
        var authority = new MetaExecutionAnchorStore.Authority(owners, fence, Optional.of(member),
                member::requireConfirmedReady);
        anchors = new MetaExecutionAnchorStore(budget -> authority, 8,
                new ProcessIncarnationStore.Identity(UUID.randomUUID().toString(), identity.getIncarnation()));
        var registration = registry.coordinatorMembershipClient(identity);
        var process = new MetaQueryOwner() {
            @Override public CoordinatorProcessFence currentProcessFence() { return member.expectedPrivatePeerFence(); }
            @Override public CurrentCoordinatorEnrollment readEnrollment(Instant deadline) {
                var response = registration.readEnrollment(deadline);
                assertTrue(response.hasEnrollment());
                assertEquals(fence, response.getEnrollment().getMemberFence());
                return response.getEnrollment();
            }
        };
        authorities = new MetaQueryJournalPublisher.Authorities(process, member::requireConfirmedReady,
                member::requireConfirmedRegistration, workflow -> {
                    throw new AssertionError("Unexpected redirection of an original query");
                }, registration::readEndpoint, catalog.on(issuer).sourceIssuerAuthority(),
                new MetaTenantMembership(catalog.sourceCatalogAuthority(), member::requireConfirmedReady),
                execution.queryJournalAuthority(), execution.on(issuer).queryJournalAuthority(),
                execution.on(provider).queryJournalAuthority());
        journal = new MetaQueryJournalPublisher(authorities, location, access, LIMIT);
        sessions = new MetaSqlSessionStore(authorities.issuer(), query -> Optional.empty());
        // Preserve the original constructor-time route check.
        catalog.qualityRuleAuthority();
        metadata = catalog;
    }

    public long mutate(QualityRuleAuthorityClient.Scope scope, QualityRuleAuthorityClient.Action action,
            String statement, SignedOidcIssuer issuer) throws Exception {
        var oauth = new OAuth2Authenticator();
        oauth.init(Map.of("issuerUri", issuer.uri(), "audience", "pangrova"));
        try (var manager = new AuthenticationManager(List.of(oauth))) {
            var authenticated = manager.authenticateForeground(new AuthenticationRequest(null, null,
                    issuer.token("pangrova", true, scope.principal()), null, Map.of(), "127.0.0.1"));
            return commit(scope, action, statement, manager, authenticated.proof().orElseThrow());
        }
    }

    public static String operation(QualityRuleAuthorityClient.Action action) {
        String name = action instanceof QualityRuleAuthorityClient.Drop drop ? drop.name()
                : ((QualityRuleAuthorityClient.Create) action).name();
        return "schedule-rule-" + action.tag() + "-" + name;
    }

    private long commit(QualityRuleAuthorityClient.Scope scope, QualityRuleAuthorityClient.Action action,
            String statement, AuthenticationManager manager, ForegroundAuthenticationProof proof) {
        var identity = member.expectedPrivatePeerFence().getIdentity();
        var principal = proof.identity();
        assertEquals(scope.principal(), principal.principal());
        var selected = authorities.tenants().resolve(principal, LIMIT);
        assertEquals(scope.tenant(), selected.active().tenant());
        var sql = sessions.open(new SqlSessionState.Owner(scope.tenant(), scope.principal()), Map.of(),
                Duration.ofMinutes(5));
        var id = operation(action);
        var query = new QuerySession(id, Map.of(), principal, scope.tenant(), Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(), new QuerySession.SourceSelection(Map.of(),
                Map.of(), Map.of()), Map.of(), false, OptionalLong.empty(), Optional.empty(), Optional.empty(),
                Optional.empty());
        var raw = QueryRequestFingerprint.request(new SubmitQueryRequest(statement, Map.of()));
        var revision = new ForegroundAuthenticationProof.ForegroundSessionRevision(
                sql.selection().sessionId(), sql.selection().revision());
        proof.bindRequest(new ForegroundAuthenticationProof.ForegroundQueryRequest(
                id, principal.principal(), Optional.of(revision), raw));
        var request = new SqlSessionAdmission.Request(query, sql.selection(), Optional.of(proof), raw);
        Runnable requireCurrent = () -> {
            selected.requireCurrent().run();
            assertEquals(principal, manager.requireIssuedForegroundProof(proof, request.foregroundBinding()));
        };
        var admission = request.freeze(sessions);
        var ticket = new QueryAcceptanceRequest(scope.principal(), Sha256Digests.sha256Hex(id),
                admission.scopedRequestFingerprint(), null, false);
        var anchor = anchors.tryAcquireLimitedQuery(id, identity.getCoordinatorId(), identity.getIncarnation(),
                Duration.ofSeconds(60), scope.tenant(), 1).orElseThrow().anchor();
        long started = System.nanoTime();
        journal.accept(id, statement, query.withSqlSessionAdmission(admission), ticket, 600_000L, anchor,
                requireCurrent);
        var initial = CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
        assertTrue(anchors.reserveCoordinatorStatement(anchor, initial.admissionExpiry()));
        var intent = new QualityRuleAuthorityClient.Intent(initial.owner(), initial.acceptanceSha256(), scope, action);
        var end = initial.admissionExpiry();
        var workflow = selected.workflow();
        workflow.limit(end);
        CoordinatorMetaSqlSessionAdmission.attestQualityRule(admission, authorities.issuer(), intent, end, workflow);
        requireCurrent.run();
        var writeRequest = MetadataWriteRequest.qualityRuleDefinition(DataQualityRule.WRITE_SCHEMA, intent, end);
        var result = metadata.write(writeRequest, workflow);
        var committed = assertInstanceOf(QualityRuleAuthorityClient.Committed.class, result, result::toString);
        var finished = Instant.now();
        var audit = new MetaQueryAudit(statement, 0, null, null, null, null,
                Duration.ofNanos(System.nanoTime() - started).toMillis(), finished, null);
        journal.terminal(initial, anchor, TerminalState.FINISHED, UUID.randomUUID(), finished.toEpochMilli(),
                new QueryTerminalOutcome(ResultDisposition.NONE, null, null), audit,
                new QueryJournalAuthorityClient.ReservationAttempt());
        anchors.recordCoordinatorExit(anchor);
        assertTrue(anchors.releaseLocallyDrainedQuery(anchor));
        sessions.close(sql.owner(), sql.selection().sessionId());
        return committed.receipt().getQualityRule().getRuleId();
    }
}
