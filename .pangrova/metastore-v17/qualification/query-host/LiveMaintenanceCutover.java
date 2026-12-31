package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.materialization.CoordinatorExecutionFence;
import org.pangrova.materialization.api.domain.MaterializationDeclaration;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.CompactionWindow;
import org.pangrova.metastore.client.CoordinatorMembershipSession;
import org.pangrova.metastore.client.ReadTaskWindow;
import org.pangrova.metastore.client.ExecutionOwnerClient;
import org.pangrova.metastore.client.MaterializationAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetadataListRequest;
import org.pangrova.metastore.client.QueryJournalAuthorityClient;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalState;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.meta.v1.TaskWindowUnavailable;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.QueryJournalMutationRequest;
import org.pangrova.protocol.meta.v1.QueryJournalMutationResponse;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.server.coordinator.governance.LiveScheduledRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Pause an already encoded Coordinator request while its independently registered peer takes over. */
public final class LiveMaintenanceCutover implements ClientInterceptor {
    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final String TENANT = "tenant-a";
    private static final String USER = "lake-owner";
    private static final String CHILD = "quality-delayed-child";
    private final AtomicReference<Runnable> handover = new AtomicReference<>();
    private final List<Object> rejected = new CopyOnWriteArrayList<>();

    @Override
    public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method, CallOptions options, Channel next) {
        return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
            private volatile boolean paused;

            @Override
            public void sendMessage(Q request) {
                if (request instanceof QueryJournalMutationRequest mutation && mutation.hasCommit()
                        || request instanceof ExecutionOwnerMutationRequest grant && grant.hasAcquireQualityRead()) {
                    var action = handover.getAndSet(null);
                    if (action != null) {
                        paused = true;
                        action.run();
                    }
                }
                super.sendMessage(request);
            }

            @Override
            public void start(Listener<S> listener, Metadata headers) {
                super.start(new SimpleForwardingClientCallListener<>(listener) {
                    @Override
                    public void onMessage(S message) {
                        if (paused) rejected.add(message);
                        super.onMessage(message);
                    }
                }, headers);
            }
        };
    }

    private ScheduledQualityTerm pause(MaintenanceLeaderElection owner, MaintenanceLeaderElection peer) {
        var epoch = owner.acquireOrRenewEpoch().orElseThrow();
        assertTrue(owner.holdsEpoch(epoch));
        assertTrue(handover.compareAndSet(null, () -> {
            assertTrue(owner.release());
            long next = peer.acquireOrRenewEpoch().orElseThrow();
            assertTrue(next > epoch && peer.holdsEpoch(next));
            System.out.println("PASS frozen request, maintenance changed owner at " + epoch + " -> " + next);
        }));
        return new ScheduledQualityTerm(owner.holderId(), epoch);
    }

    public Pending verify(VersionedTestBucket bucket, MetaRoute registry, MetaRoute source, MetaRoute execution,
            MetaClient coordinator, MetaClient taskWindow, CoordinatorMembershipSession first, MetaClient peer,
            CoordinatorMembershipSession second, MetaClient issuer, MetaClient provider,
            ExecutionAnchor anchor) throws Exception {
        var fence = first.expectedPrivatePeerFence();
        var identity = fence.getIdentity();
        var secondFence = second.expectedPrivatePeerFence();
        var route = SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(execution));
        var owners = route.executionOwner(fence, 8);
        var other = route.on(peer).executionOwner(secondFence, 8);
        var owner = new MaintenanceLeaderElection(LiveMaintenanceLeader.lease(owners, first),
                MetaLeadershipLease.maintenanceHolder(fence));
        var standby = new MaintenanceLeaderElection(LiveMaintenanceLeader.lease(other, second),
                MetaLeadershipLease.maintenanceHolder(secondFence));
        var authority = new MetaExecutionAnchorStore.Authority(owners, fence, Optional.of(first),
                first::requireConfirmedReady);
        var anchors = new MetaExecutionAnchorStore(budget -> authority, 8,
                new ProcessIncarnationStore.Identity(UUID.randomUUID().toString(), identity.getIncarnation()));
        var taskWindowRecovery = route.on(taskWindow).executionOwner(fence, 8).taskWindows();
        checkTableMaintenance(bucket, anchors, execution.authorityEpoch(), authority, new MetaExecutionAnchorStore.Authority(
                other, secondFence, Optional.of(second), second::requireConfirmedReady), taskWindowRecovery);
        var member = SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(registry))
                .coordinatorMembershipClient(identity);
        var process = new MetaQueryOwner() {
            @Override public CoordinatorProcessFence currentProcessFence() { return first.expectedPrivatePeerFence(); }
            @Override public CurrentCoordinatorEnrollment readEnrollment(Instant deadline) {
                var response = member.readEnrollment(deadline);
                assertTrue(response.hasEnrollment());
                assertEquals(fence, response.getEnrollment().getMemberFence());
                return response.getEnrollment();
            }
        };
        var catalog = SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(source));
        verifyPublicationDirectory(catalog);
        var sessions = catalog.on(issuer).sourceIssuerAuthority();
        var reader = route.on(issuer).queryJournalAuthority();
        var storage = route.on(provider).queryJournalAuthority();
        var authorities = new MetaQueryJournalPublisher.Authorities(process, first::requireConfirmedReady,
                first::requireConfirmedRegistration, workflow -> {
                    throw new AssertionError("A scheduled read cannot redirect the client");
                }, member::readEndpoint, sessions, new MetaTenantMembership(catalog.sourceCatalogAuthority(), first::requireConfirmedReady),
                route.queryJournalAuthority(), reader, storage);

        try (var access = bucket.newProvider()) {
            var publisher = new MetaQueryJournalPublisher(authorities, bucket.location(), access, LIMIT);
            // Use the slot granted by the preceding retirement proof without changing the execution limits.
            String parent = anchor.executionId();
            assertEquals(TENANT, current(owners, parent).getQueryTenant());
            long epoch = owner.acquireOrRenewEpoch().orElseThrow();
            var session = session(parent);
            var scheduled = new ScheduledQualityTerm(owner.holderId(), epoch);
            long started = System.nanoTime();
            var state = new org.pangrova.query.lifecycle.QueryStateMachine();
            state.setTenantId(TENANT);
            state.bindJournalGrant(anchor);
            var local = new org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal();
            try (var auth = new org.pangrova.security.authentication.AuthenticationManager(List.of())) {
                var journal = new MetaQueryJournalLifecycle.Authority(publisher, anchors::current, auth,
                        anchors::reserveCoordinatorStatement, anchors::recordCoordinatorExit)
                        .open(org.pangrova.coordinator.query.QueryManagerCollaborators.journal(local, null), null);
                var mismatch = assertThrows(IllegalStateException.class, () -> journal.queuedScheduledQuality(
                        "other", "SELECT 1", session, state, anchor, () -> scheduled));
                assertTrue(mismatch.getMessage().contains("original execution grant"));
                assertThrows(IllegalArgumentException.class, () -> journal.queuedScheduledQuality(
                        parent, "SELECT 1", session, state, anchor, () -> scheduled));
                assertFalse(state.hasJournalOwnership());
                assertTrue(local.latestQueryEvent(parent).isEmpty());
            }
            var accepted = publisher.publishScheduled(session, LiveScheduledRequest.fingerprint(scheduled, session),
                    anchor, scheduled, Optional.empty());
            assertTrue(anchors.reserveCoordinatorStatement(anchor, accepted.initial().admissionExpiry()));
            var before = current(owners, parent);
            assertTrue(before.hasCoordinatorWork() && !before.getCoordinatorWork().getExited());
            assertEquals(epoch, pause(owner, standby).epoch());
            var denied = assertThrows(IllegalStateException.class, () -> anchors.tryAcquireQualityRead(CHILD, anchor,
                    Duration.ofSeconds(30), TENANT));
            assertTrue(denied.getMessage().contains("PERMISSION_DENIED"), denied::toString);
            assertEquals(1, rejected.size());
            var refusal = assertInstanceOf(ExecutionOwnerMutationResponse.class, rejected.get(0));
            assertEquals(ExecutionOwnerRejected.Reason.PERMISSION_DENIED, refusal.getRejected().getReason());
            assertEquals(before, current(owners, parent));
            var absent = owners.read(CHILD, MetaCallDeadline.absoluteAfter(LIMIT));
            assertTrue(absent.hasObservation() && absent.getObservation().hasMissing(), absent::toString);
            assertEquals(2, bucket.versions().size());
            System.out.println("PASS scheduled parent with live Work cannot lend a child after takeover, "
                    + "no new owner, parent unchanged");
            var scheduledEnd = Instant.now();
            publisher.terminal(accepted.initial(), anchor, TerminalState.CANCELLED, UUID.randomUUID(),
                    scheduledEnd.toEpochMilli(), new QueryTerminalOutcome(ResultDisposition.NONE, null, null),
                    new MetaQueryAudit(null, 0, null, null, null, null,
                            Duration.ofNanos(System.nanoTime() - started).toMillis(), scheduledEnd, null),
                    new QueryJournalAuthorityClient.ReservationAttempt());
            anchors.recordCoordinatorExit(anchor);
            assertTrue(anchors.releaseLocallyDrainedQuery(anchor));
            assertTrue(current(owners, parent).getRetired());
            assertTrue(standby.release());
            assertEquals(3, bucket.versions().size());

            var subject = new SourceIssuerIntentCodec.Owner(TENANT, USER);
            String ordinary = "quality-ordinary-parent";
            started = System.nanoTime();
            // Exercise the control fence on the same live execution. No extra retained slot
            // and no authority over publication is inferred from this local selection.
            var control = MetaLeadershipLease.control(budget -> authority);
            var peerControl = MetaLeadershipLease.control(budget -> new MetaExecutionAnchorStore.Authority(
                    other, secondFence, Optional.of(second), second::requireConfirmedReady));
            try (var executionOwner = new CoordinatorExecutionAuthority(anchors, identity.getCoordinatorId(),
                    identity.getIncarnation(), Duration.ofSeconds(60));
                    var service = HighAvailabilityCoordinationService.withExternalMembership(
                            executionOwner, Optional.of(control), null)) {
                var prior = control.tryAcquire("coordinator_leader", LiveMaintenanceLeader.process(first),
                        Duration.ofSeconds(5)).orElseThrow();
                var activated = new java.util.concurrent.atomic.AtomicBoolean();
                service.onFailover(id -> {
                    var renewed = control.currentHolder("coordinator_leader").orElseThrow();
                    assertEquals(identity.getCoordinatorId(), id);
                    assertEquals(prior.holderId(), renewed.holderId());
                    assertEquals(prior.epoch(), renewed.epoch());
                    assertFalse(renewed.expiresAt().isBefore(prior.expiresAt().plusSeconds(25)));
                    activated.set(true);
                });
                service.start(identity.getCoordinatorId());
                assertTrue(activated.get());
                System.out.println("PASS reentrant control activation first renewed the exact remaining term");
                var active = service.acquireQueryOwnership(ordinary, identity.getCoordinatorId(), TENANT,
                        java.util.OptionalInt.of(1)).orElseThrow().anchor();
                checkPublicationFence(service, ordinary, peerControl, LiveMaintenanceLeader.process(second));
                var statement = Sha256Digests.sha256Hex("RUN DATA QUALITY CHECK ON lake.sales.orders");
                var scoped = SourceIssuerIntentCodec.scopedRequestCommitment(
                        subject, new SourceIssuerIntentCodec.Ordinary(), statement);
                var ticket = new QueryAcceptanceRequest(USER, Sha256Digests.sha256Hex(ordinary), scoped, null, false);
                var guard = MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(LIMIT), LIMIT);
                var receipt = publisher.publishOrdinary(subject, statement, ticket, active, 600_000L,
                        () -> first.requireConfirmedReady(guard));
                assertTrue(anchors.reserveCoordinatorStatement(active, receipt.admissionExpiry()));
                var child = anchors.tryAcquireQualityRead("quality-ordinary-child", active, Duration.ofSeconds(30),
                        TENANT).orElseThrow().anchor();
                assertEquals(active.fencingToken(),
                        current(owners, child.executionId()).getQualityParent().getFencingToken());
                var ordinaryEnd = Instant.now();
                publisher.terminal(receipt, active, TerminalState.CANCELLED, UUID.randomUUID(),
                        ordinaryEnd.toEpochMilli(), new QueryTerminalOutcome(ResultDisposition.NONE, null, null),
                        new MetaQueryAudit(null, 0, null, null, null, null,
                                Duration.ofNanos(System.nanoTime() - started).toMillis(), ordinaryEnd, null),
                        new QueryJournalAuthorityClient.ReservationAttempt());
                anchors.recordCoordinatorExit(active);
                assertFalse(anchors.releaseLocallyDrainedQuery(active));
                assertFalse(current(owners, ordinary).getRetired());
                assertTrue(anchors.releaseLocallyDrainedQuery(child));
                assertTrue(current(owners, child.executionId()).getRetired());
                // The original protected retirement belongs to the roster reconciler. Never resubmit it.
                var visible = anchors.renewOwned(identity.getCoordinatorId(), identity.getIncarnation(),
                        Duration.ofSeconds(60));
                assertTrue(visible.stream().noneMatch(grant -> ordinary.equals(grant.executionId())));
                assertTrue(current(owners, ordinary).getRetired());
            }
            var prior = bucket.versions();
            assertEquals(5, prior.size());
            System.out.println("PASS ordinary 5s admission allowed one Coordinator quality child with its own 30s "
                    + "lease, parent protected until physical retirement");

            String query = "quality-delayed-commit";
            var pending = anchors.tryAcquireLimitedQuery(query, identity.getCoordinatorId(), identity.getIncarnation(),
                    Duration.ofSeconds(60), TENANT, 1).orElseThrow().anchor();
            var grant = current(owners, query);
            var overflow = "maintenance-retention-overflow";
            assertTrue(anchors.tryAcquire(overflow, identity.getCoordinatorId(), identity.getIncarnation(),
                    Duration.ofSeconds(30)).isEmpty());
            var missing = owners.read(overflow, MetaCallDeadline.absoluteAfter(LIMIT));
            assertTrue(missing.hasObservation() && missing.getObservation().hasMissing(), missing::toString);
            assertEquals(grant, current(owners, query));
            System.out.println("PASS eight ordinary grants plus one retained group, next grant denied without residue");
            var term = pause(owner, standby);
            var delayed = session(query);
            var raw = LiveScheduledRequest.fingerprint(term, delayed);
            assertThrows(SqlSessionException.class, () -> publisher.publishScheduled(
                    delayed, raw, pending, term, Optional.empty()));
            assertEquals(2, rejected.size());
            var failure = assertInstanceOf(QueryJournalMutationResponse.class, rejected.get(1));
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, failure.getUnavailable().getReason());
            assertEquals(grant, current(owners, query));
            assertFalse(grant.hasCoordinatorWork());
            var origin = new SourceIssuerIntentCodec.ScheduledQuality(term.epoch(), fence.getGeneration(), fence.getToken());
            var key = Sha256Digests.sha256Hex("scheduled-quality-v1\0" + query);
            var request = SourceIssuerIntentCodec.scopedRequestCommitment(subject, origin, raw);
            var versions = bucket.versions();
            assertEquals(6, versions.size());
            assertTrue(versions.containsAll(prior));
            var exact = versions.stream().filter(version -> !prior.contains(version)).findFirst().orElseThrow();
            var retained = new Pending(bucket, exact, Sha256Digests.sha256Hex(bucket.readExact(exact, LIMIT)),
                    source, execution, fence, grant, subject, key, request);
            retained.verify(coordinator, issuer, provider);
            assertTrue(standby.release());
            System.out.println("PASS delayed Coordinator COMMIT rejected by Rust after cross-process takeover, "
                    + "PENDING_HELD without QUEUED, unchanged anchor, no Work, one physical original");
            return retained;
        }
    }

    public record Pending(VersionedTestBucket bucket, ExactObjectRevision original, String digest,
            MetaRoute source, MetaRoute execution, CoordinatorProcessFence fence, PersistedExecutionOwnership grant,
            SourceIssuerIntentCodec.Owner subject, String key, String request) {
        public void verify(MetaClient coordinator, MetaClient issuer, MetaClient provider) throws Exception {
            var route = SelectedMetaScope.bind(coordinator, MetaWireCodec.encodeRoute(execution));
            var owners = route.executionOwner(fence, 8);
            var child = owners.read(CHILD, MetaCallDeadline.absoluteAfter(LIMIT));
            assertTrue(child.hasObservation() && child.getObservation().hasMissing(), child::toString);
            assertEquals(grant, current(owners, grant.getAnchor().getExecutionId()));
            var sessions = SelectedMetaScope.bind(issuer, MetaWireCodec.encodeRoute(source)).sourceIssuerAuthority();
            var reader = route.on(issuer).queryJournalAuthority();
            var storage = route.on(provider).queryJournalAuthority();
            var deadline = MetaCallDeadline.absoluteAfter(LIMIT);
            var budget = MetaCallDeadline.start(deadline, LIMIT);
            var read = reader.readAcceptance(sessions, subject, key, request,
                    sessions.currentIssuerActor(deadline, budget), storage,
                    storage.currentProviderActor(deadline, budget), deadline, budget);
            assertEquals(QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_PENDING_HELD,
                    assertInstanceOf(QueryJournalAuthorityClient.RetainedCondition.class, read, read::toString).condition());
            assertEquals(6, bucket.versions().size());
            assertEquals(digest, Sha256Digests.sha256Hex(bucket.readExact(original, LIMIT)));
            System.out.println("PASS exact MinIO version and retained draft confirmed, delayed child absent");
        }
    }

    private static PersistedExecutionOwnership current(ExecutionOwnerClient owners, String query) {
        var response = owners.read(query, MetaCallDeadline.absoluteAfter(LIMIT));
        assertTrue(response.hasObservation() && response.getObservation().hasOwner(), response::toString);
        return response.getObservation().getOwner();
    }

    private static QuerySession session(String query) {
        return new QuerySession(query, Map.of(), new UserIdentity(USER, Set.of(), Map.of(), Instant.now()),
                TENANT, Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static void verifyPublicationDirectory(SelectedMetaScope client) {
        var end = MetaCallDeadline.absoluteAfter(LIMIT);
        var workflow = MetaCallDeadline.start(end, LIMIT);
        var original = new MaterializationAuthorityClient.Scope(TENANT, USER, 1, 0);
        var result = client.readList(
                MetadataListRequest.materializationPublications(MaterializationDeclaration.READ_SCHEMA, original),
                end, workflow);
        var empty = assertInstanceOf(MaterializationAuthorityClient.Observation.class, result, result::toString);
        assertEquals(0, empty.revision());
        assertTrue(empty.heads().isEmpty());
        for (var denied : List.of(
                new MaterializationAuthorityClient.Scope(TENANT, USER, 2, 0),
                new MaterializationAuthorityClient.Scope(TENANT, USER, 1, 1),
                new MaterializationAuthorityClient.Scope("tenant-b", USER, 1, 0))) {
            assertInstanceOf(MaterializationAuthorityClient.Unavailable.class,
                    client.readList(MetadataListRequest.materializationPublications(
                            MaterializationDeclaration.READ_SCHEMA, denied), end, workflow));
        }
        System.out.println("PASS publication directory distinguishes an empty tenant from stale ACL, future or foreign");
    }

    private static void checkTableMaintenance(VersionedTestBucket bucket, MetaExecutionAnchorStore anchors,
            long controlEpoch, MetaExecutionAnchorStore.Authority first,
            MetaExecutionAnchorStore.Authority second,
            org.pangrova.metastore.client.TaskWindowRecovery taskWindowRecovery) throws Exception {
        var primary = MetaLeadershipLease.tables(budget -> first);
        var peer = MetaLeadershipLease.tables(budget -> second);
        var table = UUID.randomUUID();
        var run = UUID.randomUUID();
        String key = "table-maintenance:" + table;
        String other = "table-maintenance:" + UUID.randomUUID();
        var identity = first.fence().getIdentity();
        String holder = identity.getCoordinatorId() + ":" + run;
        var grant = anchors.tryAcquire(run.toString(), identity.getCoordinatorId(), identity.getIncarnation(),
                Duration.ofSeconds(30)).orElseThrow();
        var seal = groupSeal(grant, controlEpoch);
        var bytes = seal.toByteArray();
        var digest = Sha256Digests.sha256Hex(bytes);
        ExactObjectRevision roster;
        try (var provider = bucket.newProvider()) {
            var location = bucket.location();
            var accessor = provider.accessor(location.profile());
            var path = "task-window/" + Sha256Digests.sha256Hex(TENANT) + "/"
                    + Sha256Digests.sha256Hex(run.toString()) + "/roster/" + digest + ".pb";
            var target = ReservedObjectTransfer.preflight(accessor, location, path, bytes.length, digest).target();
            roster = ReservedObjectTransfer.putOriginal(accessor, location, path, target,
                    new java.io.ByteArrayInputStream(bytes), "application/octet-stream", LIMIT);
        }
        assertEquals(digest, Sha256Digests.sha256Hex(bucket.readExact(roster, LIMIT)));
        String rival = first.fence().getIdentity().getCoordinatorId() + ":" + UUID.randomUUID();
        String successor = second.fence().getIdentity().getCoordinatorId() + ":" + UUID.randomUUID();
        Duration duration = Duration.ofSeconds(5);
        var lease = primary.tryAcquire(key, holder, duration).orElseThrow();
        assertEquals(lease, peer.currentHolder(key).orElseThrow());
        assertTrue(peer.currentHolder(other).isEmpty());
        assertEquals(lease, primary.tryAcquire(key, holder, duration).orElseThrow());
        assertTrue(primary.tryAcquire(key, rival, duration).isEmpty());
        assertFalse(primary.tryRenew(key, rival, lease.epoch(), duration));
        assertFalse(primary.release(key, rival, lease.epoch()));
        assertTrue(peer.tryAcquire(key, successor, duration).isEmpty());
        assertTrue(primary.tryRenew(key, holder, lease.epoch(), duration));
        var recovery = taskWindowRecovery;
        var slot = recovery.readOutput(ReadTaskWindow.Source.compaction(new CompactionWindow(table, run,
                lease.epoch(), 0, 0)), seal, roster, digest, Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
        var opened = slot.open(ByteString.copyFromUtf8("group-open"), MetaCallDeadline.absoluteAfter(LIMIT));
        var receipt = opened.submit();
        assertTrue(receipt.getReceipt().hasOpened(), receipt::toString);
        var paused = slot.reserve(ByteString.copyFromUtf8("group-reserve"), MetaCallDeadline.absoluteAfter(LIMIT));
        assertTrue(primary.release(key, holder, lease.epoch()));
        assertTrue(peer.currentHolder(key).isEmpty());
        var next = peer.tryAcquire(key, successor, duration).orElseThrow();
        assertTrue(next.epoch() > lease.epoch());
        assertFalse(primary.release(key, holder, lease.epoch()));
        assertEquals(next, primary.currentHolder(key).orElseThrow());
        assertEquals(TaskWindowUnavailable.Reason.PERMISSION_DENIED, paused.submit().getUnavailable().getReason());
        assertEquals(receipt.getReceipt(), recovery.resolve(opened.original(),
                MetaCallDeadline.absoluteAfter(LIMIT)).getReceipt());
        var closed = slot.closeEmpty(ByteString.copyFromUtf8("group-close"), MetaCallDeadline.absoluteAfter(LIMIT),
                receipt.getReceipt().getAppliedRevision()).submit();
        assertTrue(closed.getReceipt().getReleased(), closed::toString);
        assertEquals(0, closed.getReceipt().getSlotsReserved());
        assertTrue(anchors.release(grant));
        assertTrue(peer.release(key, successor, next.epoch()));
        System.out.println("PASS paused group Reserve rejected after takeover, original empty window released");
        System.out.println("PASS two real Coordinators kept stable table and attempt fences across takeover");
    }

    private static TaskAdmissionSealRequest groupSeal(ExecutionAnchor grant, long controlEpoch) {
        var attempt = TaskAttemptId.newBuilder().setTaskId("compact-" + UUID.randomUUID())
                .setQueryOrJobId(grant.executionId()).setPlanEpoch(1).setControlEpoch(controlEpoch)
                .setFencingToken(4_294_967_297L)
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId(UUID.randomUUID().toString()).setIncarnationId(UUID.randomUUID().toString()))
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(grant.ownerId())
                        .setOwnerIncarnation(grant.ownerIncarnation()).setFencingToken(grant.fencingToken()));
        return TaskAdmissionSealRequest.newBuilder().setAttempt(attempt)
                .setDeadlineEpochMs(grant.expiresAt().toEpochMilli()).setProtocol(CanonicalProtocolIdentity.current())
                .setCanonicalRequestChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(java.util.HexFormat.of().parseHex(
                                Sha256Digests.sha256Hex(grant.executionId()))))).build();
    }

    private static void checkPublicationFence(HighAvailabilityCoordinationService service, String execution,
            MetaLeadershipLease peer, String nextOwner) {
        String key = "coordinator_leader";
        String id = service.getLocalNodeId();
        var duration = Duration.ofSeconds(10);
        var validator = new CoordinatorExecutionFence(service, execution);
        var table = MaterializationId.parse("tenant-a/catalog.schema.daily");
        var fence = validator.issueExecutionFence(table, duration);
        assertEquals(service.localLeaderEpoch(id), fence.controlEpoch());
        validator.requireValid(fence, Instant.now());
        service.stopExternalControl();
        var next = peer.tryAcquire(key, nextOwner, duration).orElseThrow();
        assertTrue(next.epoch() > fence.controlEpoch());
        assertEquals(next.epoch(), service.getActiveLeaderEpoch());
        assertEquals(0, service.localLeaderEpoch(id));
        assertThrows(MaterializationException.class, () -> validator.requireValid(fence, Instant.now()));
        assertThrows(MaterializationException.class, () -> validator.issueExecutionFence(table, duration));
        assertTrue(peer.release(key, nextOwner, next.epoch()));
        System.out.println("PASS Materialization retained query grant during control drain and rejected successor epoch");
    }

}
