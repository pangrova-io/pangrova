package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.LiveJournalTransfer.Published;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedEvent;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedRecord;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.HistoricalOwner;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.TerminalEvent;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.RetainedCondition;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.Unavailable;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.VerifiedAcceptance;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.VerifiedAcceptedFrame;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EventFields;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalFields;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalState;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.SessionCommitted;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.VerifiedAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.OpenSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.ExecutionTenantPermit;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;
import org.pangrova.protocol.meta.v1.RootQueryJournalProviderPolicy;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Live Rust journal and fenced retirement. Only the provider's physical storage is test-local. */
record LiveQueryJournal(MetaRoute source, MetaRoute execution, LocalJournalObjects objects,
        EventFields accepted, Published initial, TerminalFields terminal, Published finished,
        PersistedExecutionOwnership retired) {
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final String QUERY = "journal-query";
    private static final Owner SUBJECT = new Owner("tenant-a", "lake-owner");
    private static final String KEY = hash("journal-idempotency-key");

    static LiveQueryJournal verify(Path work, RootQueryJournalProviderPolicy policy, MetaRoute source,
            MetaRoute execution, MetaClient coordinator, CoordinatorMembershipSession membership,
            MetaClient issuer, MetaClient provider) throws IOException {
        var objects = new LocalJournalObjects(work, policy);
        var owners = coordinator.executionOwner(execution, membership.expectedPrivatePeerFence(), 8);
        var transfer = new LiveJournalTransfer(coordinator.queryJournalAuthority(execution),
                provider.queryJournalAuthority(execution), objects);
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        var anchor = acquireTenant(owners, deadline);
        var owner = membership.requireNewQueryOwner(owners, anchor, workflow).owner();
        var sessions = issuer.sourceIssuerAuthority(source);
        var actor = sessions.currentIssuerActor(deadline, workflow);
        var identity = sessions.requireIssuerActor(SUBJECT, actor, workflow);
        var open = new OpenSession(UUID.randomUUID(), hash("journal-open-key"),
                List.of(new Property(PropertyName.CATALOG, "lake")), 300_000L);
        var opened = sessions.mutateSession(identity, open, deadline, workflow);
        var session = assertInstanceOf(SessionCommitted.class, opened, opened::toString);
        var query = new FreezeQuery(identity, QUERY, session.session(), session.revision(), hash("SELECT 1"),
                session.properties());
        // A valid open session, current process and occupied tenant slot cannot replace a frozen admission.
        var guessedTime = Instant.now();
        var guessed = SourceIssuerIntentCodec.admissionCommitment(query, guessedTime, session.expiresAt());
        var denied = event(owner, query, guessed, guessedTime);
        var refused = transfer.coordinator().mutate(denied.reserve(objects.target(denied), deadline), workflow);
        assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                assertInstanceOf(Unavailable.class, refused, refused::toString).reason());
        var absent = issuer.queryJournalAuthority(execution).readAcceptance(source, SUBJECT, KEY,
                denied.requestFingerprint(), actor, transfer.provider(),
                transfer.provider().currentProviderActor(deadline, workflow), deadline, workflow);
        assertEquals(QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_ABSENT,
                assertInstanceOf(RetainedCondition.class, absent, absent::toString).condition());
        objects.requireObjectCount(0);

        var freeze = sessions.freeze(query, deadline, workflow);
        var selected = assertInstanceOf(VerifiedAdmission.class, freeze, freeze::toString);
        selected.requireLive(workflow);
        var admission = selected.admission();
        assertEquals(query, admission.original());
        var fields = event(owner, query, admission.admissionSha256(), admission.admittedAt());
        var initial = transfer.publish(fields, 0, deadline, workflow);
        objects.requireObjectCount(1);
        var pending = owners.read(QUERY, deadline).getObservation();
        assertTrue(pending.hasOwner());
        assertFalse(pending.getRetirementReady());
        var blocked = owners.begin(retire(pending.getOwner(), "pending"), deadline).submit();
        assertEquals(ExecutionOwnerRejected.Reason.PROTECTED, blocked.getRejected().getReason(), blocked::toString);

        assertEquals(owner, membership.requireExistingExecutionOwner(owners, anchor, workflow).owner());
        var terminal = new TerminalFields(owner, TerminalState.FINISHED, UUID.randomUUID(),
                Instant.now().toEpochMilli(), fields.acceptanceSha256());
        var finished = transfer.publish(terminal, initial.revision(), deadline, workflow);
        workflow.requireLive();
        var ready = owners.read(QUERY, deadline).getObservation();
        assertTrue(ready.getRetirementReady(), ready::toString);
        var done = owners.begin(retire(ready.getOwner(), "finished"), deadline).submit();
        assertTrue(done.getReceipt().getAnchor().getRetired(), done::toString);
        var journal = new LiveQueryJournal(source, execution, objects, fields, initial, terminal, finished,
                done.getReceipt().getAnchor());
        journal.requirePersisted(owners, issuer, provider);
        return journal;
    }

    /** Fresh role-4 and role-8 reads, including after restart. Never replay START or create a replacement. */
    void requirePersisted(ExecutionOwnerClient owners, MetaClient issuer, MetaClient provider) throws IOException {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        var observation = owners.read(QUERY, deadline).getObservation();
        assertEquals(retired, observation.getOwner());
        assertFalse(observation.getRetirementReady());
        var reader = issuer.queryJournalAuthority(execution);
        var storage = provider.queryJournalAuthority(execution);
        var issuerActor = issuer.sourceIssuerAuthority(source).currentIssuerActor(deadline, workflow);
        var providerActor = storage.currentProviderActor(deadline, workflow);
        var result = reader.readAcceptance(source, SUBJECT, KEY, accepted.requestFingerprint(), issuerActor,
                storage, providerActor, deadline, workflow);
        var retained = assertInstanceOf(VerifiedAcceptance.class, result, result::toString);
        retained.requireLive(workflow);
        assertEquals(expected(), retained.record());
        var redeemed = storage.redeemAcceptedFrame(retained, providerActor, deadline, workflow);
        var frame = assertInstanceOf(VerifiedAcceptedFrame.class, redeemed, redeemed::toString);
        assertEquals(finished.revision(), frame.observation().getPrimaryRevision());
        objects.requirePolicy(frame.observation().getProviderPolicy());
        assertTrue(frame.remainingNanos(workflow) > 0);
        objects.requireOriginal(accepted, frame.record().accepted().reference());
        assertTrue(frame.remainingNanos(workflow) > 0);
        objects.requireOriginal(terminal, frame.record().terminal().orElseThrow().reference());
        frame.requireLive(workflow);
        objects.requireObjectCount(2);
    }

    private AcceptedRecord expected() {
        var owner = accepted.owner();
        var anchor = owner.anchor();
        var original = new HistoricalOwner(QUERY, anchor.ownerId(), anchor.ownerIncarnation(),
                anchor.fencingToken(), owner.coordinatorCertificate(), owner.enrollmentRevision());
        var first = new AcceptedEvent(accepted.eventId(), accepted.timestampMillis(), initial.reference(),
                accepted.acceptanceSha256());
        var last = new TerminalEvent(terminal.state().tag(), terminal.eventId(), terminal.timestampMillis(),
                finished.reference());
        return new AcceptedRecord(original, SUBJECT, KEY, accepted.requestFingerprint(), accepted.admissionSha256(),
                Optional.empty(), true, accepted.retentionMillis(), first, Optional.of(last));
    }

    private static EventFields event(DdlOwner owner, FreezeQuery query, String admission, Instant admitted) {
        var eventId = UUID.randomUUID();
        return new EventFields(owner, SUBJECT, KEY, SourceIssuerIntentCodec.scopedRequestCommitment(query),
                admission, Optional.empty(), true, 600_000L, eventId, admitted.toEpochMilli(),
                QueryJournalIntentCodec.eventAcceptanceSha256(admission, eventId));
    }

    private static ExecutionAnchor acquireTenant(ExecutionOwnerClient owners, Instant deadline) {
        var permit = ExecutionTenantPermit.newBuilder().setTenantId(SUBJECT.tenant()).setMaxConcurrentQueries(1);
        var request = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(QUERY)
                .setOperationId(ByteString.copyFromUtf8("journal-acquire"))
                .setAcquireFresh(ExecutionAcquireFresh.newBuilder().setTenantPermit(permit).setLeaseMillis(60_000));
        var reply = owners.begin(request.build(), deadline).submit();
        assertTrue(reply.hasReceipt(), reply::toString);
        var anchor = reply.getReceipt().getAnchor().getAnchor();
        return new ExecutionAnchor(anchor.getExecutionId(), anchor.getOwnerId(), anchor.getOwnerIncarnation(),
                anchor.getFencingToken(), MetaWireCodec.decodeInstant(anchor.getAcquiredAt()),
                MetaWireCodec.decodeInstant(anchor.getExpiresAt()));
    }

    private static ExecutionOwnerMutationRequest retire(PersistedExecutionOwnership current, String stage) {
        var anchor = current.getAnchor();
        var expected = ExecutionExpectedOwner.newBuilder().setOwnerId(anchor.getOwnerId())
                .setOwnerIncarnation(anchor.getOwnerIncarnation()).setFencingToken(anchor.getFencingToken())
                .setVersion(current.getVersion());
        return ExecutionOwnerMutationRequest.newBuilder().setExecutionId(QUERY)
                .setOperationId(ByteString.copyFromUtf8("journal-retire-" + stage))
                .setRetireOwner(ExecutionRetireOwner.newBuilder().setExpected(expected)).build();
    }

    private static String hash(String text) {
        return Sha256Digests.sha256Hex(text.getBytes(StandardCharsets.UTF_8));
    }
}
