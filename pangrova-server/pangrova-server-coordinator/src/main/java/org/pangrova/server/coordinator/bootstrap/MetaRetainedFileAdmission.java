package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.SourceTaskIntentCodec;
import org.pangrova.metastore.client.WriteQualityRules;
import org.pangrova.protocol.catalog.OriginalRetainedFile;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** One authenticated FILE copy. A normal query admission alone confers no retained-input authority. */
final class MetaRetainedFileAdmission implements QuerySession.RetainedFileAuthority {
    private final String query;
    private final String tenant;
    private final QueryAcceptanceRequest request;
    private final QualifiedTableName target;
    private final TrustedRetainedFileInsertSource source;
    private final ForegroundAuthenticationProof proof;
    private MetaQueryJournalLifecycle.AdmissionGuard guard;
    private Instant authenticatedAt;
    private volatile MetaQueryJournalPublisher.ScheduledEvent accepted;
    private String fileInput;
    private boolean submitted;
    private volatile Binding attested;

    private record Binding(SourceTaskIntentCodec.Plan plan, UUID table, long revision) {}

    MetaRetainedFileAdmission(String query, String tenant, QueryAcceptanceRequest request, QualifiedTableName target,
            TrustedRetainedFileInsertSource source, ForegroundAuthenticationProof proof) {
        if (query.isBlank() || tenant.isBlank() || request.explicitKey() || request.ownerEndpoint() == null
                || !request.principal().equals(proof.identity().principal()) || target.equals(source.table())) {
            throw denied();
        }
        this.query = query;
        this.tenant = tenant;
        this.request = request;
        this.target = target;
        this.source = source;
        this.proof = proof;
    }

    @Override public String queryId() { return query; }
    @Override public String tenantId() { return tenant; }
    @Override public String principal() { return request.principal(); }
    UserIdentity user() { return proof.identity(); }
    ForegroundAuthenticationProof foregroundProof() { requireCurrent(); return proof; }
    QueryAcceptanceRequest originalRequest() { requireCurrent(); return event().request(); }

    synchronized void verifyForeground(ForegroundAuthenticationProof supplied, Runnable current) {
        if (proof != supplied || guard != null || !(current instanceof MetaQueryJournalLifecycle.AdmissionGuard active)
                || !tenant.equals(active.tenant().tenantId())) throw denied();
        active.run();
        guard = active;
        authenticatedAt = Instant.now();
    }

    synchronized void bind(MetaQueryJournalPublisher.ScheduledEvent event, Runnable current) {
        if (guard == null || guard != current || accepted != null) throw denied();
        guard.run();
        var admission = event.admission();
        var initial = event.initial();
        var issuer = event.issuer();
        var actor = new SourceIssuerIntentCodec.Owner(tenant, principal());
        var origin = new SourceIssuerIntentCodec.Ordinary();
        var scoped = SourceIssuerIntentCodec.scopedRequestCommitment(actor, origin, request.requestFingerprint());
        var expected = new QueryAcceptanceRequest(principal(), request.idempotencyKeyDigest(), scoped,
                request.ownerEndpoint(), false);
        if (!event.request().equals(expected) || !issuer.owner().equals(actor) || !initial.subject().equals(actor)
                || !query.equals(initial.owner().anchor().executionId())
                || !admission.original().equals(new SourceIssuerIntentCodec.FreezeQuery(issuer, query, origin,
                        request.requestFingerprint(), java.util.List.of()))
                || !admission.expiresAt().equals(initial.admissionExpiry())
                || admission.admittedAt().toEpochMilli() != initial.timestampMillis()
                || !initial.acceptanceSha256().equals(QueryJournalIntentCodec.eventAcceptanceSha256(
                        admission.admissionSha256(), initial.eventId()))) throw denied();
        accepted = event;
    }

    MetaQueryJournalPublisher.InitialQueryEvent binding() { return event().initial(); }

    private MetaQueryJournalPublisher.ScheduledEvent event() {
        return Objects.requireNonNull(accepted, "Missing accepted FILE query");
    }

    void requireCurrent() {
        var original = event();
        guard.identity().run();
        if (!original.admission().expiresAt().isAfter(Instant.now())) throw denied();
    }

    void requireWriter(QuerySession session, QualifiedTableName name) {
        if (session.retainedFileAuthority().orElseThrow() != this || !session.queryId().equals(query)
                || !session.tenantId().equals(tenant) || !user().equals(session.userIdentity())
                || !target.equals(name) || session.sqlSessionAdmission().isPresent()
                || session.stageImportWrite().isPresent() || session.internalMaterializationExecution()) throw denied();
        requireCurrent();
    }

    synchronized String requireInput(OriginalRetainedFile original) {
        requireCurrent();
        var file = source.file();
        if (!query.equals(original.executionId()) || !source.table().equals(original.source())
                || !source.field().equals(original.column()) || !source.destinationColumn().equals(original.destination())
                || !tenant.equals(original.snapshot().tenant()) || source.version() != original.snapshot().version()
                || !source.membershipId().equals(original.snapshot().membershipId())
                || !file.publicationId().equals(original.publicationId()) || !file.mimeType().equals(original.mimeType())
                || !Sha256Digests.sha256Hex(file.uri()).equals(original.locatorSha256())
                || !file.object().checksum().equals(original.contentSha256())
                || file.object().size() != original.revision().sizeBytes()
                || fileInput != null && !fileInput.equals(original.inputSha256())) throw denied();
        fileInput = original.inputSha256();
        return event().admission().admissionSha256();
    }

    private SourceIssuerAuthorityClient.VerifiedAdmission verify(CoordinatorMetaRuntime runtime,
            Instant expires, MetaCallDeadline workflow, Runnable current) {
        var original = event();
        current.run();
        // Authentication issuer and execution owner have independent enrollments.
        var writer = original.initial().owner();
        if (!writer.equals(MetaQueryOwner.from(runtime).requireOwner(writer.anchor(), query, expires))) throw denied();
        var client = runtime.sourceIssuerAuthority();
        var actor = client.currentIssuerActor(expires, workflow);
        if (!client.requireIssuerActor(original.initial().subject(), actor, workflow).equals(original.issuer())) {
            throw denied();
        }
        var result = client.readAdmission(original.admission().original(), original.originalDeadline(), expires, workflow);
        if (!(result instanceof SourceIssuerAuthorityClient.VerifiedAdmission live)
                || !live.admission().equals(original.admission())) throw denied();
        live.requireLive(workflow);
        current.run();
        return live;
    }

    synchronized void attestBlobTaskPlan(CoordinatorMetaRuntime runtime, SourceTaskIntentCodec.Plan plan, UUID table,
            long acl, Instant deadline, MetaCallDeadline workflow) {
        var original = event();
        var owner = plan.owner();
        var to = owner.source();
        if (fileInput == null || !fileInput.equals(owner.retainedFileSha256().orElseThrow())
                || !binding().owner().equals(owner.coordinator()) || !owner.principal().equals(principal())
                || !owner.admissionSha256().equals(original.admission().admissionSha256())
                || !tenant.equals(to.tenant()) || !target.catalog().equals(to.catalog())
                || !target.schema().equals(to.schema()) || !target.table().equals(to.table())
                || owner.baseVersion() <= 0 || acl <= 0) throw denied();
        var next = new Binding(plan, table, acl);
        if (submitted && !next.equals(attested)) throw denied();
        var live = verify(runtime, deadline, workflow, guard);
        if (submitted) return;
        submitted = true;
        var result = runtime.sourceIssuerAuthority().issueSubject(original.issuer(), live, authenticatedAt, deadline,
                plan.commitment(), deadline, workflow);
        if (!(result instanceof SourceIssuerAuthorityClient.SubjectCommitted)) throw denied();
        attested = next;
    }

    SourceIssuerIntentCodec.Issuer attestWriteQuality(CoordinatorMetaRuntime runtime, WriteQualityRules.Original gate,
            Instant expires, MetaCallDeadline workflow) {
        var selected = Objects.requireNonNull(attested, "Missing original FILE plan");
        var owner = selected.plan().owner();
        var scope = gate.scope();
        var to = owner.source();
        if (!binding().acceptanceSha256().equals(gate.acceptanceSha256()) || !gate.owner().equals(owner.coordinator())
                || !scope.principal().equals(principal()) || !scope.tableUuid().equals(selected.table())
                || scope.authorizationRevision() != selected.revision() || !tenant.equals(scope.tenant())
                || !target.catalog().equals(scope.catalog()) || !target.schema().equals(scope.schema())
                || !target.table().equals(scope.table()) || !scope.catalogIncarnation().equals(to.deploymentIncarnation())
                || gate.catalogRevision() != to.deploymentRevision() || gate.expectedHeadRevision() != owner.baseHeadRevision()) {
            throw denied();
        }
        requireCurrent();
        var membership = new MetaTenantMembership(runtime.sourceCatalogAuthority(), runtime::requireTenantReady)
                .resolve(principal(), tenant, java.util.OptionalLong.of(scope.authorizationRevision()), expires, workflow);
        verify(runtime, expires, workflow, guard.forPublication(membership));
        return event().issuer();
    }

    private static SecurityException denied() {
        return new SecurityException("Retained FILE differs from the authenticated original write");
    }
}
