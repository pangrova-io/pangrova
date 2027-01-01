package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.LiveCoordinatorWork.ExitOrder;
import org.pangrova.metastore.client.LiveCoordinatorWork.Step;
import org.pangrova.metastore.client.LiveJournalTransfer.Delivery;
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
import org.pangrova.metastore.client.SourceAuthorityActorClient.VerifiedCurrentActor;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.Rejected;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.SessionCommitted;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.VerifiedAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.OpenSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.ScheduledQuality;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionTenantPermit;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;
import org.pangrova.protocol.meta.v1.RootQueryJournalProviderPolicy;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Live Rust journal and fenced retirement. Only the provider's physical storage is test-local. */
record LiveQueryJournal(MetaRoute source, MetaRoute execution, LocalJournalObjects objects,
        Completed session, Completed ordinary, Completed assignment, LiveSessionAssignment retained,
        Optional<Completed> revoked) {
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final String QUERY = "journal-query";
    private static final Owner SUBJECT = new Owner("tenant-a", "lake-owner");
    private static final String KEY = hash("journal-idempotency-key");
    private static final String ORDINARY = "journal-ordinary";
    private static final String REVOKED = "journal-revoked";
    private static final String ORDINARY_KEY = hash("journal-ordinary-key");
    private static final String RAW = hash("SELECT 1");

    static LiveQueryJournal verify(Path work, RootQueryJournalProviderPolicy policy, MetaRoute source,
            MetaRoute execution, MetaClient coordinator, MetaClient taskWindow,
            CoordinatorMembershipSession membership, MetaClient issuer, MetaClient provider,
            Optional<LiveReadTask> readTask) throws IOException {
        var objects = new LocalJournalObjects(work, policy);
        var fence = membership.expectedPrivatePeerFence();
        var owners = coordinator.executionOwner(execution, fence, 8);
        var windows = taskWindow.executionOwner(execution, fence, 8).taskWindows();
        var transfer = new LiveJournalTransfer(execution, coordinator, provider, objects);
        var sessions = issuer.sourceIssuerAuthority(source);
        var publisher = new Publisher(source, sessions, issuer.queryJournalAuthority(execution),
                membership, owners, windows, transfer, readTask, work);

        var first = publisher.begin(QUERY);
        var identity = sessions.requireIssuerActor(SUBJECT, first.actor(), first.workflow());
        var open = new OpenSession(UUID.randomUUID(), hash("journal-open-key"),
                List.of(new Property(PropertyName.CATALOG, "lake")), 300_000L);
        var opened = sessions.mutateSession(identity, open, first.deadline(), first.workflow());
        var session = assertInstanceOf(SessionCommitted.class, opened, opened::toString);
        var selected = new SourceIssuerIntentCodec.Session(session.session(), session.revision());
        var query = new FreezeQuery(identity, QUERY, selected, RAW, session.properties());
        var withoutSession = new SourceIssuerIntentCodec.Ordinary();
        var sql = publisher.publish(first, new Request(query, KEY, session.expiresAt(),
                new FreezeQuery(identity, QUERY, withoutSession, RAW, List.of()), ExitOrder.BEFORE_TERMINAL),
                0, Delivery.DIRECT);

        // The same tenant has only one permit. This grant requires the SQL journal's actual retirement.
        // A different Worker needs its own admitted query. It cannot claim the first window.
        Optional<Completed> revoked = Optional.empty();
        if (readTask.isPresent()) {
            var extra = publisher.begin(REVOKED);
            var actor = sessions.requireIssuerActor(SUBJECT, extra.actor(), extra.workflow());
            var independent = new FreezeQuery(actor, REVOKED, withoutSession, RAW, List.of());
            revoked = Optional.of(publisher.publish(extra, new Request(independent, hash("revoked-key"), extra.deadline(),
                    new FreezeQuery(actor, REVOKED, selected, RAW, session.properties()), ExitOrder.AFTER_TERMINAL),
                    2, Delivery.DIRECT));
        }
        // The original Worker remains eligible for its own output after the peer revocation.
        int published = revoked.isPresent() ? 4 : 2;
        var next = publisher.begin(ORDINARY);
        var current = sessions.requireIssuerActor(SUBJECT, next.actor(), next.workflow());
        var plain = new FreezeQuery(current, ORDINARY, withoutSession, RAW, List.of());
        var ordinary = publisher.publish(next, new Request(plain, ORDINARY_KEY, next.deadline(),
                new FreezeQuery(current, ORDINARY, selected, RAW, session.properties()), ExitOrder.AFTER_TERMINAL),
                published, Delivery.DROP_RECEIPT);
        assertNotEquals(sql.accepted().requestFingerprint(), ordinary.accepted().requestFingerprint());
        assertNotEquals(sql.accepted().admissionSha256(), ordinary.accepted().admissionSha256());

        var setting = publisher.begin("journal-set");
        var writer = sessions.requireIssuerActor(SUBJECT, setting.actor(), setting.workflow());
        var initial = new OpenSession(UUID.randomUUID(), hash("set-open-key"), session.properties(), 10_000L);
        var created = sessions.mutateSession(writer, initial, setting.deadline(), setting.workflow());
        var head = assertInstanceOf(SessionCommitted.class, created, created::toString);
        var statement = hash("SET 'schema' = 'analytics'");
        var set = new FreezeQuery(writer, "journal-set", new SourceIssuerIntentCodec.Session(head.session(), 0),
                statement, head.properties());
        var retained = new LiveSessionAssignment(initial, set, head.expiresAt());
        var assignment = publisher.publish(setting, new Request(set, hash("set-operation"), head.expiresAt(),
                new FreezeQuery(writer, set.query(), withoutSession, statement, List.of()), ExitOrder.AFTER_TERMINAL,
                Optional.of(retained)), published + 2, Delivery.DIRECT);

        var journal = new LiveQueryJournal(source, execution, objects, sql, ordinary, assignment, retained, revoked);
        journal.verifyRecords(owners, issuer, provider);
        return journal;
    }

    /** Hold the exact same registration across renewal and re-election. Only the epoch changes. */
    static QualityHistory verifyQuality(Path work, RootQueryJournalProviderPolicy policy,
            MetaRoute source, MetaRoute execution,
            MetaClient coordinator, CoordinatorMembershipSession membership, MetaClient issuer, MetaClient provider)
            throws IOException, InterruptedException {
        var objects = new LocalJournalObjects(work, policy);
        var fence = membership.expectedPrivatePeerFence();
        var owners = coordinator.executionOwner(execution, fence, 8);
        var transfer = new LiveJournalTransfer(execution, coordinator, provider, objects);
        var sessions = issuer.sourceIssuerAuthority(source);
        var reader = issuer.queryJournalAuthority(execution);
        var publisher = new Publisher(source, sessions, reader, membership, owners, transfer, Optional.empty(), work);
        var initial = owners.begin(LiveMaintenanceTerm.acquisition("quality"), MetaCallDeadline.absoluteAfter(LIMIT))
                .submit().getReceipt().getLeadership();
        assertEquals(fence, initial.getHolder());
        var origin = new ScheduledQuality(initial.getEpoch(), fence.getGeneration(), fence.getToken());
        var valid = publisher.begin("quality-current");
        var identity = sessions.requireIssuerActor(SUBJECT, valid.actor(), valid.workflow());
        var read = new FreezeQuery(identity, "quality-current", origin, RAW, List.of());
        var ordinary = new FreezeQuery(identity, read.query(), new SourceIssuerIntentCodec.Ordinary(), RAW, List.of());
        var renewed = owners.begin(LiveMaintenanceTerm.renew("quality-renew", initial), valid.deadline())
                .submit().getReceipt().getLeadership();
        assertEquals(initial.getEpoch(), renewed.getEpoch());
        assertEquals(fence, renewed.getHolder());
        var completed = publisher.publish(valid, new Request(read, hash("quality-current-key"), valid.deadline(),
                ordinary, ExitOrder.AFTER_TERMINAL), 0, Delivery.DIRECT);
        System.out.println("PASS scheduled quality QUEUED under renewed maintenance epoch " + renewed.getEpoch()
                + ", verified terminal and retirement for " + completed.accepted().owner().anchor().executionId());

        var parentObjects = new LocalJournalObjects(Files.createDirectory(work.resolve("quality-parent")), policy);
        var parentPublisher = new Publisher(source, sessions, reader, membership, owners,
                new LiveJournalTransfer(execution, coordinator, provider, parentObjects), Optional.empty(), work);
        var parent = parentPublisher.qualityParent(origin);

        var stale = publisher.begin("quality-stale");
        var actor = sessions.requireIssuerActor(SUBJECT, stale.actor(), stale.workflow());
        var second = new FreezeQuery(actor, "quality-stale", origin, RAW, List.of());
        var request = new Request(second, hash("quality-stale-key"), stale.deadline(),
                new FreezeQuery(actor, second.query(), new SourceIssuerIntentCodec.Ordinary(), RAW, List.of()),
                ExitOrder.AFTER_TERMINAL);
        var frozen = sessions.freeze(second, stale.deadline(), stale.workflow());
        var authorization = assertInstanceOf(VerifiedAdmission.class, frozen, frozen::toString);
        authorization.requireLive(stale.workflow());
        var admission = authorization.admission();
        var fields = request.event(stale.owner(), admission.admissionSha256(), admission.admittedAt());
        var prepared = transfer.prepare(fields, 0, stale.deadline(), stale.workflow(), Delivery.DIRECT);
        objects.requireObjectCount(3);
        assertTrue(owners.begin(LiveMaintenanceTerm.release("quality-release", renewed), stale.deadline())
                .submit().getReceipt().getLeadership().getReleased());
        var replacement = owners.begin(LiveMaintenanceTerm.acquisition("quality-replace"), stale.deadline())
                .submit().getReceipt().getLeadership();
        assertTrue(replacement.getEpoch() > renewed.getEpoch());
        assertEquals(fence, replacement.getHolder());
        stale.workflow().requireLive();
        var denied = transfer.coordinator().mutate(prepared.commit(), stale.workflow());
        assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                assertInstanceOf(Unavailable.class, denied, denied::toString).reason());
        var pending = reader.readAcceptance(sessions, SUBJECT, request.key(), fields.requestFingerprint(),
                stale.actor(), transfer.provider(), transfer.provider().currentProviderActor(stale.deadline(),
                        stale.workflow()), stale.deadline(), stale.workflow());
        assertEquals(QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_PENDING_HELD,
                assertInstanceOf(RetainedCondition.class, pending, pending::toString).condition());
        transfer.requireHeldInitial(prepared, stale.deadline(), stale.workflow());
        objects.requireOriginal(fields, prepared.reference());
        objects.requireObjectCount(3);
        var blocked = owners.begin(tenantRequest("quality-contender"), stale.deadline()).submit();
        assertEquals(ExecutionOwnerRejected.Reason.TENANT_CAPACITY, blocked.getRejected().getReason());
        var recovery = new LiveScheduledQualityRecovery(owners, sessions, reader, transfer, objects, fields, prepared);
        recovery.requireProtected(renewed, replacement, stale.deadline());
        assertTrue(owners.begin(LiveMaintenanceTerm.release("quality-finish", replacement), stale.deadline())
                .submit().getReceipt().getLeadership().getReleased());
        System.out.println("PASS scheduled quality stale QUEUED rejected after verification at "
                + renewed.getEpoch() + " -> " + replacement.getEpoch() + ", original retained and slot still charged");
        return new QualityHistory(recovery.verifyAfterExpiry(replacement), parent.work(), parent.child().orElseThrow());
    }

    record QualityHistory(LiveScheduledQualityRecovery.Closed scheduled, LiveCoordinatorWork.History parent,
            LiveQualityRead child) {
        void verifyRestart(MetaRoute source, MetaRoute execution, MetaClient coordinator, MetaClient issuer,
                MetaClient provider) throws IOException {
            scheduled.verifyRestart(source, execution, coordinator, issuer, provider);
            var owners = coordinator.executionOwner(execution, child.grant().original().getOwner(), 8);
            var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
            parent.requirePersisted(owners, deadline);
            child.requirePersisted(owners, deadline);
            System.out.println("PASS restarted Rust recovered exact parent Work, child grant and both retirements");
        }
    }

    private record Request(FreezeQuery query, String key, Instant expiresAt, FreezeQuery otherOrigin,
            ExitOrder exitOrder, Optional<LiveSessionAssignment> assignment) {
        Request(FreezeQuery query, String key, Instant expiresAt, FreezeQuery otherOrigin, ExitOrder exitOrder) {
            this(query, key, expiresAt, otherOrigin, exitOrder, Optional.empty());
        }

        EventFields event(DdlOwner owner, String admission, Instant admitted) {
            var eventId = UUID.randomUUID();
            return new EventFields(owner, SUBJECT, key, SourceIssuerIntentCodec.scopedRequestCommitment(query),
                    admission, assignment.map(value -> SourceIssuerIntentCodec.assignmentStatementCommitment(
                            admission, LiveSessionAssignment.ASSIGNMENT)), true, 600_000L, eventId, admitted.toEpochMilli(),
                    QueryJournalIntentCodec.eventAcceptanceSha256(admission, eventId));
        }
    }

    private record Attempt(Instant deadline, MetaCallDeadline workflow, DdlOwner owner, VerifiedCurrentActor actor) {}

    private record Publisher(MetaRoute source, SourceIssuerAuthorityClient issuer, QueryJournalAuthorityClient reader,
            CoordinatorMembershipSession membership, ExecutionOwnerClient owners, TaskWindowRecovery windows,
            LiveJournalTransfer transfer, Optional<LiveReadTask> readTask, Path directory) {
        Publisher(MetaRoute source, SourceIssuerAuthorityClient issuer, QueryJournalAuthorityClient reader,
                CoordinatorMembershipSession membership, ExecutionOwnerClient owners, LiveJournalTransfer transfer,
                Optional<LiveReadTask> readTask, Path directory) {
            this(source, issuer, reader, membership, owners, null, transfer, readTask, directory);
        }
        Attempt begin(String id) {
            var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
            var workflow = MetaCallDeadline.start(deadline, LIMIT);
            var anchor = acquireTenant(owners, id, deadline);
            var owner = membership.requireNewQueryOwner(owners, anchor, workflow).owner();
            return new Attempt(deadline, workflow, owner, issuer.currentIssuerActor(deadline, workflow));
        }

        Completed qualityParent(ScheduledQuality wrongOrigin) throws IOException {
            var attempt = begin(LiveQualityRead.PARENT);
            var actor = issuer.requireIssuerActor(SUBJECT, attempt.actor(), attempt.workflow());
            var ordinary = new FreezeQuery(actor, LiveQualityRead.PARENT, new SourceIssuerIntentCodec.Ordinary(),
                    RAW, List.of());
            var other = new FreezeQuery(actor, LiveQualityRead.PARENT, wrongOrigin, RAW, List.of());
            return publish(attempt, new Request(ordinary, hash("quality-parent-key"), attempt.deadline(), other,
                    ExitOrder.AFTER_TERMINAL), 0, Delivery.DIRECT);
        }

        Completed publish(Attempt attempt, Request request, int previousObjects, Delivery delivery)
                throws IOException {
            var deadline = attempt.deadline();
            var workflow = attempt.workflow();
            var owner = attempt.owner();
            var query = request.query();
            assertEquals(query.query(), owner.anchor().executionId());
            var objects = transfer.objects();

            // A current process and occupied tenant slot cannot replace an original frozen admission.
            var guessedTime = Instant.now();
            var guessed = SourceIssuerIntentCodec.admissionCommitment(query, guessedTime, request.expiresAt());
            var denied = request.event(owner, guessed, guessedTime);
            var refused = transfer.coordinator().mutate(denied.reserve(objects.target(denied), deadline), workflow);
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                    assertInstanceOf(Unavailable.class, refused, refused::toString).reason());
            var absent = reader.readAcceptance(issuer, SUBJECT, request.key(), denied.requestFingerprint(),
                    attempt.actor(), transfer.provider(), transfer.provider().currentProviderActor(deadline, workflow),
                    deadline, workflow);
            assertEquals(QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_ABSENT,
                    assertInstanceOf(RetainedCondition.class, absent, absent::toString).condition());
            objects.requireObjectCount(previousObjects);

            var freeze = issuer.freeze(query, deadline, workflow);
            var selected = assertInstanceOf(VerifiedAdmission.class, freeze, freeze::toString);
            selected.requireLive(workflow);
            var admission = selected.admission();
            assertEquals(query, admission.original());
            assertEquals(request.expiresAt(), admission.expiresAt());
            // Preserve the query ID, issuer, raw SQL and original deadline. Only the actual origin may reopen it.
            var wrong = issuer.readAdmission(request.otherOrigin(), deadline, deadline, workflow);
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                    assertInstanceOf(Rejected.class, wrong, wrong::toString).reason());
            var changedDeadline = issuer.readAdmission(query, deadline.minusMillis(1), deadline, workflow);
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                    assertInstanceOf(Rejected.class, changedDeadline, changedDeadline::toString).reason());
            var read = issuer.readAdmission(query, deadline, deadline, workflow);
            var reopened = assertInstanceOf(VerifiedAdmission.class, read, read::toString);
            reopened.requireLive(workflow);
            assertEquals(admission, reopened.admission());

            var fields = request.event(owner, admission.admissionSha256(), admission.admittedAt());
            var work = new LiveCoordinatorWork(owners, deadline);
            var grant = work.requireMissingJournalDenied(query.query());
            var initial = transfer.publish(fields, 0, deadline, workflow, delivery);
            objects.requireObjectCount(previousObjects + 1);
            Optional<LiveReadTask.Active> active = Optional.empty();
            if (readTask.isPresent() && request.assignment().isEmpty()) {
                var task = readTask.orElseThrow();
                var current = task.approval(fields, deadline, REVOKED.equals(query.query()));
                current.requireDenied();
                var window = LiveReadWindow.open(directory, java.util.Objects.requireNonNull(windows), current, deadline);
                switch (query.query()) {
                    case QUERY -> current.requireDenied();
                    case ORDINARY -> task.verifyOpen(source, fields, deadline, current);
                    case REVOKED -> task.verifyRevocation(fields, deadline, current);
                    default -> throw new AssertionError("Unexpected read task");
                }
                window.closeUnsent(current);
                current.requireDenied();
                active = Optional.of(current);
            }
            boolean parent = LiveQualityRead.PARENT.equals(query.query());
            if (parent) LiveQualityRead.requireDenied(work, grant, "no-work");
            var reservation = work.reserve(grant, initial.revision());
            if (query.origin() instanceof ScheduledQuality) {
                LiveQualityRead.requireDenied(work, reservation.state(), "scheduled");
            }
            var child = parent ? Optional.of(LiveQualityRead.acquire(work, reservation)) : Optional.<Step>empty();
            active.ifPresent(LiveReadTask.Active::requireDenied);
            assertEquals(owner, membership.requireExistingExecutionOwner(owners, owner.anchor(), workflow).owner());
            request.assignment().ifPresent(assignment -> assignment.apply(issuer, owner, deadline, workflow));
            var terminal = new TerminalFields(owner, TerminalState.FINISHED, UUID.randomUUID(),
                    Instant.now().toEpochMilli(), fields.acceptanceSha256());
            // Keep the issued claim unchanged while the same original record acquires its terminal event.
            var provider = transfer.provider();
            var actor = provider.currentProviderActor(deadline, workflow);
            var initialRead = reader.readAcceptance(issuer, SUBJECT, request.key(), fields.requestFingerprint(),
                    attempt.actor(), provider, actor, deadline, workflow);
            var before = assertInstanceOf(VerifiedAcceptance.class, initialRead, initialRead::toString);
            assertTrue(before.record().terminal().isEmpty());
            assertEquals(initial.reference(), before.record().accepted().reference());
            Step exit;
            Published finished;
            if (request.exitOrder() == ExitOrder.BEFORE_TERMINAL) {
                exit = work.exit(reservation, reservation.revision());
                work.requireProtected(exit.state(), "terminal-pending");
                finished = transfer.publish(terminal, exit.revision(), deadline, workflow, delivery);
            } else {
                finished = transfer.publish(terminal, reservation.revision(), deadline, workflow, delivery);
                work.requireProtected(reservation.state(), "work-pending");
                exit = work.exit(reservation, finished.revision());
            }
            active.ifPresent(LiveReadTask.Active::requireDenied);
            var stale = provider.redeemAcceptedFrame(before, actor, deadline, workflow);
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                    assertInstanceOf(Unavailable.class, stale, stale::toString).reason());
            before.requireLive(workflow);
            var updated = reader.readAcceptance(issuer, SUBJECT, request.key(), fields.requestFingerprint(),
                    attempt.actor(), provider, actor, deadline, workflow);
            var after = assertInstanceOf(VerifiedAcceptance.class, updated, updated::toString);
            var readback = provider.redeemAcceptedFrame(after, actor, deadline, workflow);
            var frame = assertInstanceOf(VerifiedAcceptedFrame.class, readback, readback::toString);
            assertEquals(finished.revision(), frame.observation().getPrimaryRevision());
            assertEquals(before.record().accepted(), frame.record().accepted());
            assertEquals(finished.reference(), frame.record().terminal().orElseThrow().reference());
            // Reopen both original COMMIT receipts while the process still owns its tenant grant.
            initial.commit().requireKnown(transfer.coordinator(), deadline, workflow);
            finished.commit().requireKnown(transfer.coordinator(), deadline, workflow);
            workflow.requireLive();
            objects.requireObjectCount(previousObjects + 2);
            var retired = child.map(acquired -> LiveQualityRead.retire(work, exit, acquired));
            // Even after both proofs are present, only the fenced retirement may release the tenant slot.
            var blocked = owners.begin(tenantRequest(query.query() + "-contender"), deadline).submit();
            assertEquals(ExecutionOwnerRejected.Reason.TENANT_CAPACITY, blocked.getRejected().getReason(),
                    blocked::toString);
            var history = work.retire(reservation, exit, finished.revision());
            if (parent) {
                assertTrue(history.retirement().revision() > retired.orElseThrow().retirement().revision());
                System.out.println("PASS child retirement did not release tenant slot before parent retirement at "
                        + history.retirement().revision());
            }
            return new Completed(fields, initial, terminal, finished, history, retired);
        }
    }

    /** Fresh role-4 and role-8 reads, including after restart. Never replay START or create a replacement. */
    void requirePersisted(ExecutionOwnerClient owners, MetaClient issuer, MetaClient provider)
            throws IOException, InterruptedException {
        verifyRecords(owners, issuer, provider);
        retained.verifyAfterRestart(issuer.sourceIssuerAuthority(source));
    }

    private void verifyRecords(ExecutionOwnerClient owners, MetaClient issuer, MetaClient provider) throws IOException {
        var reader = issuer.queryJournalAuthority(execution);
        var storage = provider.queryJournalAuthority(execution);
        var records = new java.util.ArrayList<>(List.of(session, ordinary, assignment));
        revoked.ifPresent(records::add);
        for (var completed : records) {
            var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
            var workflow = MetaCallDeadline.start(deadline, LIMIT);
            var accepted = completed.accepted();
            completed.work().requirePersisted(owners, deadline);
            var sessions = issuer.sourceIssuerAuthority(source);
            var issuerActor = sessions.currentIssuerActor(deadline, workflow);
            // Custody is historical. Independent status deadlines preserve the original ACK even after restart.
            completed.initial().custody().requireKnown(storage, deadline, workflow);
            completed.finished().custody().requireKnown(storage, deadline, workflow);
            var providerActor = storage.currentProviderActor(deadline, workflow);
            var other = completed == session ? ordinary : session;
            var mismatch = reader.readAcceptance(sessions, SUBJECT, accepted.idempotencySha256(),
                    other.accepted().requestFingerprint(), issuerActor, storage, providerActor, deadline, workflow);
            assertEquals(QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_CONFLICT,
                    assertInstanceOf(RetainedCondition.class, mismatch, mismatch::toString).condition());
            var result = reader.readAcceptance(sessions, SUBJECT, accepted.idempotencySha256(),
                    accepted.requestFingerprint(), issuerActor, storage, providerActor, deadline, workflow);
            var retained = assertInstanceOf(VerifiedAcceptance.class, result, result::toString);
            retained.requireLive(workflow);
            assertEquals(completed.expected(), retained.record());
            var redeemed = storage.redeemAcceptedFrame(retained, providerActor, deadline, workflow);
            var frame = assertInstanceOf(VerifiedAcceptedFrame.class, redeemed, redeemed::toString);
            assertEquals(completed.finished().revision(), frame.observation().getPrimaryRevision());
            objects.requirePolicy(frame.observation().getProviderPolicy());
            assertTrue(frame.remainingNanos(workflow) > 0);
            objects.requireOriginal(accepted, frame.record().accepted().reference());
            assertTrue(frame.remainingNanos(workflow) > 0);
            objects.requireOriginal(completed.terminal(), frame.record().terminal().orElseThrow().reference());
            frame.requireLive(workflow);
            verifyHistory(issuer, reader, storage, completed);
        }
        objects.requireObjectCount(records.size() * 2L);
    }

    private void verifyHistory(MetaClient issuer, QueryJournalAuthorityClient reader,
            QueryJournalAuthorityClient storage, Completed completed) throws IOException {
        var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(deadline, LIMIT);
        var sessions = issuer.sourceIssuerAuthority(source);
        var issuerActor = sessions.currentIssuerActor(deadline, workflow);
        var providerActor = storage.currentProviderActor(deadline, workflow);
        String queryId = completed.expected().owner().queryId();
        var missing = reader.readQueryHistory(sessions, SUBJECT, queryId + "-absent", issuerActor,
                storage, providerActor, deadline, workflow);
        assertEquals(QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_ABSENT,
                assertInstanceOf(RetainedCondition.class, missing, missing::toString).condition());
        var result = reader.readQueryHistory(sessions, SUBJECT, queryId, issuerActor,
                storage, providerActor, deadline, workflow);
        var selected = assertInstanceOf(VerifiedAcceptance.class, result, result::toString);
        selected.requireLive(workflow);
        assertEquals(completed.expected(), selected.record());
        var redeemed = storage.redeemAcceptedFrame(selected, providerActor, deadline, workflow);
        var frame = assertInstanceOf(VerifiedAcceptedFrame.class, redeemed, redeemed::toString);
        assertEquals(completed.finished().revision(), frame.observation().getPrimaryRevision());
        assertEquals(completed.expected(), frame.record());
        frame.requireLive(workflow);
    }

    private record Completed(EventFields accepted, Published initial, TerminalFields terminal, Published finished,
            LiveCoordinatorWork.History work, Optional<LiveQualityRead> child) {
        AcceptedRecord expected() {
            var owner = accepted.owner();
            var anchor = owner.anchor();
            var original = new HistoricalOwner(anchor.executionId(), anchor.ownerId(), anchor.ownerIncarnation(),
                    anchor.fencingToken(), owner.coordinatorCertificate(), owner.enrollmentRevision());
            var first = new AcceptedEvent(accepted.eventId(), accepted.timestampMillis(), initial.reference(),
                    accepted.acceptanceSha256());
            var last = new TerminalEvent(terminal.state().tag(), terminal.eventId(), terminal.timestampMillis(),
                    finished.reference());
            return new AcceptedRecord(original, SUBJECT, accepted.idempotencySha256(), accepted.requestFingerprint(),
                    accepted.admissionSha256(), accepted.assignmentStatementSha256(), true, accepted.retentionMillis(),
                    first,
                    Optional.of(last));
        }
    }

    /** A live, nonterminal ordinary admission, using the same issuer, owner and physical transfer as SQL. */
    static DdlOwner startShuffle(Path directory, RootQueryJournalProviderPolicy policy, MetaRoute source,
            MetaRoute execution, MetaClient coordinator, CoordinatorMembershipSession membership,
            MetaClient issuer, MetaClient provider, String queryId) throws IOException {
        var owners = coordinator.executionOwner(execution, membership.expectedPrivatePeerFence(), 8);
        var transfer = new LiveJournalTransfer(execution, coordinator, provider,
                new LocalJournalObjects(directory, policy));
        var sessions = issuer.sourceIssuerAuthority(source);
        var publisher = new Publisher(source, sessions, issuer.queryJournalAuthority(execution),
                membership, owners, transfer, Optional.empty(), directory);
        var attempt = publisher.begin(queryId);
        var actor = sessions.requireIssuerActor(SUBJECT, attempt.actor(), attempt.workflow());
        var request = new FreezeQuery(actor, queryId, new SourceIssuerIntentCodec.Ordinary(), RAW, List.of());
        var frozen = sessions.freeze(request, attempt.deadline(), attempt.workflow());
        var verified = assertInstanceOf(VerifiedAdmission.class, frozen, frozen::toString);
        verified.requireLive(attempt.workflow());
        var admission = verified.admission();
        var fields = new Request(request, hash(queryId + "-key"), attempt.deadline(), request,
                ExitOrder.BEFORE_TERMINAL).event(attempt.owner(), admission.admissionSha256(), admission.admittedAt());
        transfer.publish(fields, 0, attempt.deadline(), attempt.workflow(), Delivery.DIRECT);
        return attempt.owner();
    }

    static ExecutionOwnerMutationRequest tenantRequest(String id) {
        var permit = ExecutionTenantPermit.newBuilder().setTenantId(SUBJECT.tenant()).setMaxConcurrentQueries(1);
        return ExecutionOwnerMutationRequest.newBuilder().setExecutionId(id)
                .setOperationId(ByteString.copyFromUtf8(id + "-acquire"))
                .setAcquireFresh(ExecutionAcquireFresh.newBuilder().setTenantPermit(permit).setLeaseMillis(60_000))
                .build();
    }

    static ExecutionAnchor acquireTenant(ExecutionOwnerClient owners, String id, Instant deadline) {
        var reply = owners.begin(tenantRequest(id), deadline).submit();
        assertTrue(reply.hasReceipt(), reply::toString);
        var anchor = reply.getReceipt().getAnchor().getAnchor();
        return new ExecutionAnchor(anchor.getExecutionId(), anchor.getOwnerId(), anchor.getOwnerIncarnation(),
                anchor.getFencingToken(), MetaWireCodec.decodeInstant(anchor.getAcquiredAt()),
                MetaWireCodec.decodeInstant(anchor.getExpiresAt()));
    }

    private static String hash(String text) {
        return Sha256Digests.sha256Hex(text.getBytes(StandardCharsets.UTF_8));
    }
}
