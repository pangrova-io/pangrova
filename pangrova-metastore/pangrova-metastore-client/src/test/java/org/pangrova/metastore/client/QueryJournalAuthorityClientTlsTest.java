package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CurrentSourceActorObservation;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptanceObservation;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptedEvent;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptedFrameClaim;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptedFrameObservation;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptanceRequest;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptanceResponse;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptedFrameRequest;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptedFrameResponse;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.QueryJournalEntered;
import org.pangrova.protocol.meta.v1.QueryJournalMutationReceipt;
import org.pangrova.protocol.meta.v1.QueryJournalMutationRequest;
import org.pangrova.protocol.meta.v1.QueryJournalMutationResponse;
import org.pangrova.protocol.meta.v1.QueryJournalProgressOutcome;
import org.pangrova.protocol.meta.v1.QueryJournalProviderPolicyObservation;
import org.pangrova.protocol.meta.v1.QueryJournalServiceGrpc;
import org.pangrova.protocol.meta.v1.QueryJournalTerminalEvent;
import org.pangrova.protocol.meta.v1.QueryJournalTransferObservation;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPurpose;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadCurrentJournalProviderActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorResponse;
import org.pangrova.protocol.meta.v1.ReadQueryJournalTransferRequest;
import org.pangrova.protocol.meta.v1.ReadQueryJournalTransferResponse;
import org.pangrova.protocol.meta.v1.ResolveQueryJournalRequest;
import org.pangrova.protocol.meta.v1.ResolveQueryJournalResponse;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.RootScopeArchivePolicy;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Actual generated gRPC mutual TLS client fixture; not a claim of linked Rust or cloud provider. */
final class QueryJournalAuthorityClientTlsTest {
    @TempDir Path temporary;
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/execution-owner/v1").toByteArray(), 1, 1, 1);
    private static final MetaRoute SOURCE_ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1);
    private static final QueryJournalTransferPurpose LIVE =
            QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER;
    private static final UUID EVENT = UUID.fromString("08080808-0808-0808-0808-080808080808");
    private static final String CONTENT = "06".repeat(32);
    private static final String EVENT_ACCEPTANCE = "0c".repeat(32);

    @Test
    void currentActorDistinguishesDenialFromUnavailableAndMalformedResponses() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.queryJournalAuthority(ROUTE);
            ActorFailureAssertions.check(response -> {
                f.service.actorFailure = response;
                var deadline = Instant.now().plusSeconds(10);
                client.currentProviderActor(deadline, workflow(deadline));
            });
        }
    }

    @Test
    void retainedTerminalDeadlineAcceptsTheLastExactMillisecondAndRejectsOverflow() throws IOException {
        var service = new FixtureService();
        long last = Long.MAX_VALUE - service.draft.retentionMillis();
        var record = QueryJournalAcceptedRecordCodec.decode(service.acceptedBody(last), 65536);
        assertEquals(Instant.ofEpochMilli(Long.MAX_VALUE), record.replayValidThrough().orElseThrow());
        assertThrows(IOException.class,
                () -> QueryJournalAcceptedRecordCodec.decode(service.acceptedBody(last + 1), 65536));
    }

    @Test
    void retainedExecutionCountsScalarsWithoutNarrowingHistoricalProcessNames() throws IOException {
        var service = new FixtureService();
        String scalar = Character.toString(0x1F680);
        String query = scalar.repeat(128);
        String coordinator = "c".repeat(4096);
        String incarnation = "i".repeat(4096);
        var anchor = new ExecutionAnchor(query, coordinator, incarnation, 5, Instant.ofEpochSecond(1),
                Instant.ofEpochSecond(100));
        var owner = new SourceCatalogIntentCodec.DdlOwner(anchor, "04".repeat(32), 6);
        var body = service.acceptedBody(null, owner);
        var historical = QueryJournalAcceptedRecordCodec.decode(body, 65536).owner();
        assertEquals(query, historical.queryId());
        assertEquals(coordinator, historical.coordinatorId());
        assertEquals(incarnation, historical.coordinatorIncarnation());

        // Replace only the first framed string with 129 scalars in the same 512 bytes.
        var excess = ByteString.copyFromUtf8(scalar.repeat(127) + "\u00e9\u00e9");
        assertEquals(512, excess.size());
        var changed = body.substring(0, Short.BYTES).concat(excess)
                .concat(body.substring(Short.BYTES + excess.size()));
        assertEquals(body.size(), changed.size());
        assertThrows(IOException.class, () -> QueryJournalAcceptedRecordCodec.decode(changed, 65536));
    }

    @Test
    void retainedEventsRebuildTheOriginalBytesWithoutAnExecutionLease() throws IOException {
        var service = new FixtureService();
        var draft = service.draft;
        var anchor = new ExecutionAnchor("query-historical", "c".repeat(4096), "worker-1", 99,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(10));
        var owner = new SourceCatalogIntentCodec.DdlOwner(anchor, "37".repeat(32), 27);
        var queued = QueryJournalAcceptedRecordCodec.decode(service.acceptedBody(null, owner), 65536);
        var expected = new QueryJournalIntentCodec.EventFields(owner, draft.subject(), draft.idempotencySha256(),
                draft.requestFingerprint(), draft.admissionSha256(), Optional.empty(), draft.explicitKey(),
                draft.retentionMillis(), EVENT, draft.timestampMillis(), EVENT_ACCEPTANCE);
        assertArrayEquals(expected.canonicalBytes(), QueryJournalIntentCodec.acceptedBytes(queued));
        assertThrows(IllegalArgumentException.class, () -> QueryJournalIntentCodec.terminalBytes(queued));
        long timestamp = draft.timestampMillis() + 1;
        var statement = Optional.of("ab".repeat(32));
        var original = QueryJournalAcceptedRecordCodec.decode(service.acceptedBody(timestamp, owner, statement), 65536);
        var assigned = new QueryJournalIntentCodec.EventFields(owner, draft.subject(), draft.idempotencySha256(),
                draft.requestFingerprint(), draft.admissionSha256(), statement, draft.explicitKey(),
                draft.retentionMillis(), EVENT, draft.timestampMillis(), EVENT_ACCEPTANCE);
        var terminal = new QueryJournalIntentCodec.TerminalFields(owner, QueryJournalIntentCodec.TerminalState.FINISHED,
                new UUID(1, 1), timestamp, EVENT_ACCEPTANCE);
        assertArrayEquals(assigned.canonicalBytes(), QueryJournalIntentCodec.acceptedBytes(original));
        assertArrayEquals(terminal.canonicalBytes(), QueryJournalIntentCodec.terminalBytes(original));
    }

    @Test
    void joinedTerminalRetainsInitialOwnerAndBindsOnlyTheNewEventToTheSuccessor() throws IOException {
        var service = new FixtureService();
        var old = service.draft.owner();
        var timestamp = service.draft.timestampMillis() + 1;
        var successor = new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("query", "successor", "next", 9,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(20)), "06".repeat(32), 12);
        var initial = QueryJournalAcceptedRecordCodec.decode(service.acceptedBody(null), 65_536);
        var record = QueryJournalAcceptedRecordCodec.decode(
                service.acceptedBody(timestamp, old, Optional.empty(), successor), 65_536);
        assertEquals(initial.owner(), record.owner());
        assertArrayEquals(QueryJournalIntentCodec.acceptedBytes(initial), QueryJournalIntentCodec.acceptedBytes(record));
        var expected = new QueryJournalIntentCodec.TerminalFields(successor,
                QueryJournalIntentCodec.TerminalState.FINISHED, new UUID(1, 1), timestamp, EVENT_ACCEPTANCE);
        assertArrayEquals(expected.canonicalBytes(), QueryJournalIntentCodec.terminalBytes(record));
        assertThrows(IOException.class, () -> QueryJournalAcceptedRecordCodec.decode(
                service.acceptedBody(timestamp, old, Optional.empty(), old), 65_536));
        assertThrows(IOException.class, () -> QueryJournalAcceptedRecordCodec.decode(
                service.acceptedBody(timestamp, old, Optional.of("ab".repeat(32)), successor), 65_536));
    }

    @Test
    void guardedCommitPrecedesTheOnlyLegalTerminalAndCannotBeUsedForAnAssignment() throws IOException {
        var service = new FixtureService();
        long timestamp = service.draft.timestampMillis() + 1;
        var queued = QueryJournalAcceptedRecordCodec.decode(service.acceptedBody(), 65536);
        var finished = QueryJournalAcceptedRecordCodec.decode(service.acceptedBody(timestamp), 65536);
        var receipt = org.pangrova.protocol.meta.v1.QueryJournalWriteCommit.newBuilder()
                .setSourceKind(org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_MANAGED_ICEBERG)
                .setOperationId(bytes("31".repeat(32))).setIntentSha256(bytes("35".repeat(32)))
                .setAbsoluteDeadline(at(Instant.ofEpochSecond(15))).setCommittedAt(log().toBuilder().setIndex(18))
                .setAcceptanceSha256(bytes(EVENT_ACCEPTANCE)).setCommitFingerprint(bytes(CONTENT))
                .setTableUuid(bytes("1a".repeat(16))).setExpectedHeadRevision(4).setCommittedHeadRevision(5)
                .setMetadataLocationSha256(bytes("c5".repeat(32))).setNamespaceRevision(11);
        var primary = QueryJournalAcceptanceObservation.newBuilder().setApplied(log())
                .setExecutionRetired(false).setWriteCommit(receipt).setPrimaryRevision(18).build();
        for (var kind : java.util.List.of(
                org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_LANCE_ORDINARY_SLOT,
                org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_PUBLICATION)) {
            var mixed = receipt.clone().setSourceKind(kind).setPublicationSha256(bytes(CONTENT));
            var invalid = primary.toBuilder().setWriteCommit(mixed).build();
            assertThrows(StatusRuntimeException.class, () -> new QueryJournalWrite(invalid, queued));
            mixed.clearMetadataLocationSha256().clearNamespaceRevision();
            if (kind == org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_PUBLICATION) {
                mixed.setCommittedHeadRevision(18);
            }
            var nativeCommit = primary.toBuilder().setWriteCommit(mixed).build();
            assertEquals(CONTENT, new QueryJournalWrite(nativeCommit, queued).commitFingerprint());
        }
        assertEquals(CONTENT, new QueryJournalWrite(primary, queued).commitFingerprint());
        var closed = primary.toBuilder().setExecutionRetired(true).setPrimaryRevision(19).build();
        assertEquals(CONTENT, new QueryJournalWrite(closed, finished).commitFingerprint());
        assertThrows(StatusRuntimeException.class, () -> new QueryJournalWrite(primary, finished));
        var end = finished.terminal().orElseThrow();
        for (var state : java.util.List.of(QueryJournalIntentCodec.TerminalState.FAILED,
                QueryJournalIntentCodec.TerminalState.CANCELLED)) {
            var invalid = new QueryJournalAcceptedRecordCodec.TerminalEvent(
                    state.tag(), end.eventId(), end.timestampMillis(), end.reference());
            var record = new QueryJournalAcceptedRecordCodec.AcceptedRecord(finished.owner(), finished.subject(),
                    finished.originalKeySha256(), finished.originalScopedRequestSha256(), finished.sqlAdmissionSha256(),
                    finished.assignmentStatementSha256(), finished.explicitKey(), finished.retentionMillis(),
                    finished.accepted(), Optional.of(invalid));
            assertThrows(StatusRuntimeException.class, () -> new QueryJournalWrite(closed, record));
        }
        var assignment = QueryJournalAcceptedRecordCodec.decode(service.acceptedBody(timestamp,
                service.draft.owner(), Optional.of("ab".repeat(32))), 65536);
        assertThrows(StatusRuntimeException.class, () -> new QueryJournalWrite(closed, assignment));
    }

    @Test
    void exactSelectedStarterAndOriginalDeadlineAllowOnlyOneClaim() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var workflow = workflow(deadline);
            var client = f.client.queryJournalAuthority(ROUTE);
            var genuine = client.currentProviderActor(deadline, workflow);
            var actor = client.requireProviderActor(genuine, workflow);
            var draft = f.service.draft;
            var selector = draft.selector();
            var selected = assertInstanceOf(QueryJournalAuthorityClient.VerifiedTransfer.class,
                    client.readTransfer(selector, false, LIVE, deadline, workflow));
            long remaining = selected.remainingNanos(workflow);
            assertTrue(remaining > 0 && remaining <= Duration.ofSeconds(4).toNanos());
            var action = QueryJournalIntentCodec.start(selector, actor, false, deadline);
            var entered = assertInstanceOf(QueryJournalAuthorityClient.Entered.class, client.mutate(action, workflow));
            IntentEnvelopeAssertions.assertEnvelope(f.service.lastMutation.getStart(), 3,
                    action.canonicalOriginalBody(), action.intentSha256());
            assertEquals(QueryJournalIntentCodec.startCommitment(selector, actor, draft.target(), false, deadline),
                    entered.claimStart(selector, genuine, selected, false, deadline, workflow));
            assertThrows(IllegalStateException.class,
                    () -> entered.claimStart(selector, genuine, selected, false, deadline, workflow));
            var replay = assertInstanceOf(QueryJournalAuthorityClient.Committed.class,
                    client.mutate(action, workflow));
            assertEquals(entered.receipt(), replay.receipt());
            var resolution = assertInstanceOf(QueryJournalAuthorityClient.Committed.class,
                    client.resolve(action, deadline, workflow));
            assertEquals(replay.receipt(), resolution.receipt());
            assertEquals(2, f.service.mutations.get());
        }
    }

    @Test
    void changedCanonicalReservationAndMalformedEnteredNeverStartProvider() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var workflow = workflow(deadline);
            var client = f.client.queryJournalAuthority(ROUTE);
            var actor = client.requireProviderActor(client.currentProviderActor(deadline, workflow), workflow);
            var selector = f.service.draft.selector();
            for (int mode : new int[] {13, 14}) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> client.readTransfer(selector, false, LIVE, deadline, workflow)).getStatus().getCode());
            }
            f.service.mode = 1;
            assertThrows(IllegalArgumentException.class,
                    () -> client.readTransfer(selector, false, LIVE, deadline, workflow));
            assertEquals(0, f.service.mutations.get());
            f.service.mode = 2;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> client.mutate(QueryJournalIntentCodec.start(selector, actor, false, deadline), workflow))
                    .getStatus().getCode());
            assertEquals(1, f.service.mutations.get());
        }
    }

    @Test
    void lateExactAckUsesIndependentCustodyDeadlineAndNeverRestarts() throws Exception {
        try (var f = new Fixture()) {
            Instant expired = Instant.now().minusSeconds(1);
            Instant custody = Instant.now().plusSeconds(20);
            var workflow = workflow(custody);
            var client = f.client.queryJournalAuthority(ROUTE);
            var actor = client.requireProviderActor(client.currentProviderActor(custody, workflow), workflow);
            var selector = f.service.draft.selector();
            var target = f.service.draft.target();
            var start = QueryJournalIntentCodec.start(selector, actor, false, expired);
            assertThrows(StatusRuntimeException.class, () -> client.mutate(start, workflow));
            assertEquals(0, f.service.mutations.get());
            var original = new TransferObject(target.target().acknowledged("exact-original-version"), CONTENT);
            var ack = QueryJournalIntentCodec.acknowledge(selector, actor,
                    QueryJournalIntentCodec.startCommitment(selector, actor, target, false, expired),
                    target, original, false, custody);
            f.service.mode = 3;
            var known = assertInstanceOf(QueryJournalAuthorityClient.Committed.class,
                    client.mutate(ack, workflow(custody)));
            assertEquals(at(custody), known.receipt().getOriginalDeadline());
            assertEquals(1, f.service.mutations.get());
        }
    }

    @Test
    void terminalAuditRequiresItsOwnClaimAndNeverReopensExpiredReplayOrRetirement() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var workflow = workflow(deadline);
            var journal = f.issuerClient.queryJournalAuthority(ROUTE);
            var provider = f.client.queryJournalAuthority(ROUTE);
            var sessions = f.issuerClient.sourceIssuerAuthority(SOURCE_ROUTE);
            var issuer = sessions.currentIssuerActor(deadline, workflow);
            var actor = provider.currentProviderActor(deadline, workflow);
            var draft = f.service.draft;
            String queryId = draft.owner().anchor().executionId();
            f.service.mode = 22;
            var audit = assertInstanceOf(QueryJournalAuthorityClient.VerifiedAcceptance.class,
                    journal.readTerminalAudit(sessions, draft.subject(), queryId, issuer, provider, actor,
                            deadline, workflow));
            assertTrue(audit.record().replayValidThrough().orElseThrow().isBefore(Instant.now()));
            assertEquals(Optional.empty(), audit.executionRetired(workflow));
            var frames = assertInstanceOf(QueryJournalAuthorityClient.VerifiedAcceptedFrame.class,
                    provider.redeemAcceptedFrame(audit, actor, deadline, workflow));
            assertTrue(frames.record().terminal().isPresent());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                    journal.readQueryHistory(sessions, draft.subject(), queryId, issuer, provider, actor,
                            deadline, workflow)).getStatus().getCode());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                    journal.readTerminalAudit(sessions, draft.subject(), "other", issuer, provider, actor,
                            deadline, workflow)).getStatus().getCode());
            for (int mode : new int[] {0, 23, 24}) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                        journal.readTerminalAudit(sessions, draft.subject(), queryId, issuer, provider, actor,
                                deadline, workflow)).getStatus().getCode());
            }
        }
    }

    @Test
    void historyRequiresTheExactQueryAndOriginalDigestsInBothRecordAndClaim() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var workflow = workflow(deadline);
            var journal = f.issuerClient.queryJournalAuthority(ROUTE);
            var provider = f.client.queryJournalAuthority(ROUTE);
            var sessions = f.issuerClient.sourceIssuerAuthority(SOURCE_ROUTE);
            var issuer = sessions.currentIssuerActor(deadline, workflow);
            var actor = provider.currentProviderActor(deadline, workflow);
            var draft = f.service.draft;
            String queryId = draft.owner().anchor().executionId();
            var wrongChannel = f.client.sourceIssuerAuthority(SOURCE_ROUTE);
            assertThrows(IllegalArgumentException.class, () -> journal.readQueryHistory(wrongChannel,
                    draft.subject(), queryId, issuer, provider, actor, deadline, workflow));
            var selected = assertInstanceOf(QueryJournalAuthorityClient.VerifiedAcceptance.class,
                    journal.readQueryHistory(sessions, draft.subject(), queryId, issuer, provider, actor,
                            deadline, workflow));
            assertEquals(draft.idempotencySha256(), selected.record().originalKeySha256());
            assertEquals(draft.requestFingerprint(), selected.record().originalScopedRequestSha256());
            selected.requireLive(workflow);
            assertEquals(Optional.empty(), selected.executionRetired(workflow));
            assertThrows(IllegalArgumentException.class, () -> journal.readQueryHistory(sessions,
                    draft.subject(), AnchorIdentity.ROOT_RECOVERY_EXECUTION, issuer, provider, actor, deadline, workflow));
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                    journal.readQueryHistory(sessions, draft.subject(), "another-query", issuer, provider,
                            actor, deadline, workflow)).getStatus().getCode());
            for (int mode : new int[] {17, 18}) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                        journal.readQueryHistory(sessions, draft.subject(), queryId, issuer, provider, actor,
                                deadline, workflow)).getStatus().getCode());
            }
        }
    }

    @Test
    void retirementEvidenceRequiresTheSameWorkflowAndACommittedTerminalOnTheIdLookup() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var workflow = workflow(deadline);
            var journal = f.issuerClient.queryJournalAuthority(ROUTE);
            var provider = f.client.queryJournalAuthority(ROUTE);
            var sessions = f.issuerClient.sourceIssuerAuthority(SOURCE_ROUTE);
            var issuer = sessions.currentIssuerActor(deadline, workflow);
            var actor = provider.currentProviderActor(deadline, workflow);
            var draft = f.service.draft;
            String queryId = draft.owner().anchor().executionId();
            f.service.mode = 19;
            var live = assertInstanceOf(QueryJournalAuthorityClient.VerifiedAcceptance.class,
                    journal.readQueryHistory(sessions, draft.subject(), queryId, issuer, provider, actor,
                            deadline, workflow));
            assertEquals(Optional.of(false), live.executionRetired(workflow));
            f.service.mode = 20;
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                    journal.readQueryHistory(sessions, draft.subject(), queryId, issuer, provider, actor,
                            deadline, workflow)).getStatus().getCode());
            f.service.mode = 21;
            var retired = assertInstanceOf(QueryJournalAuthorityClient.VerifiedAcceptance.class,
                    journal.readQueryHistory(sessions, draft.subject(), queryId, issuer, provider, actor,
                            deadline, workflow));
            assertEquals(Optional.of(true), retired.executionRetired(workflow));
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                    retired.executionRetired(workflow(deadline))).getStatus().getCode());
            for (int mode : new int[] {19, 21}) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                        journal.readAcceptance(sessions, draft.subject(), draft.idempotencySha256(),
                                draft.requestFingerprint(), issuer, provider, actor, deadline, workflow))
                        .getStatus().getCode());
            }
        }
    }

    @Test
    void retainedFrameRequiresBothActualRoleSpecificChannelsAndExactOriginalReceipt() throws Exception {
        try (var f = new Fixture()) {
            Instant deadline = Instant.now().plusSeconds(20);
            var workflow = workflow(deadline);
            var journal = f.issuerClient.queryJournalAuthority(ROUTE);
            var provider = f.client.queryJournalAuthority(ROUTE);
            var sessions = f.issuerClient.sourceIssuerAuthority(SOURCE_ROUTE);
            var issuer = sessions.currentIssuerActor(deadline, workflow);
            var actualProvider = provider.currentProviderActor(deadline, workflow);
            var draft = f.service.draft;
            var selected = assertInstanceOf(QueryJournalAuthorityClient.VerifiedAcceptance.class,
                    journal.readAcceptance(sessions, draft.subject(), draft.idempotencySha256(),
                            draft.requestFingerprint(), issuer, provider, actualProvider, deadline, workflow));
            var verified = assertInstanceOf(QueryJournalAuthorityClient.VerifiedAcceptedFrame.class,
                    provider.redeemAcceptedFrame(selected, actualProvider, deadline, workflow));
            assertEquals(draft.owner().anchor().executionId(), verified.record().owner().queryId());
            assertEquals("original-accepted", verified.record().accepted().reference().revision().versionId());
            assertEquals(draft.idempotencySha256(), verified.record().originalKeySha256());
            long remaining = verified.remainingNanos(workflow);
            assertTrue(remaining > 0 && remaining <= Duration.ofSeconds(4).toNanos());
            for (int mode : new int[] {15, 16}) {
                f.service.mode = mode;
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                        () -> provider.redeemAcceptedFrame(selected, actualProvider, deadline, workflow))
                        .getStatus().getCode());
            }
            f.service.mode = 4;
            assertThrows(StatusRuntimeException.class,
                    () -> provider.redeemAcceptedFrame(selected, actualProvider, deadline, workflow));
            f.service.mode = 5;
            assertThrows(StatusRuntimeException.class,
                    () -> provider.redeemAcceptedFrame(selected, actualProvider, deadline, workflow));
            f.service.mode = 6;
            assertThrows(StatusRuntimeException.class,
                    () -> provider.redeemAcceptedFrame(selected, actualProvider, deadline, workflow));
            f.service.mode = 7;
            assertThrows(StatusRuntimeException.class,
                    () -> provider.redeemAcceptedFrame(selected, actualProvider, deadline, workflow));
            assertThrows(StatusRuntimeException.class,
                    () -> journal.redeemAcceptedFrame(selected, actualProvider, deadline, workflow));
            assertEquals(0, f.service.mutations.get());
        }
    }

    @Test
    void ambiguousAckAndCommitResolveOnlyTheOriginalReceiptAndNeverRecoverStartPermission() throws Exception {
        try (var f = new Fixture()) {
            var client = f.client.queryJournalAuthority(ROUTE);
            var draft = f.service.draft;
            var actor = new QueryJournalIntentCodec.ProviderActor(f.service.certificate, 3);
            var deadline = Instant.now().plusSeconds(40);
            var target = draft.target();
            var exact = new TransferObject(target.target().acknowledged("exact-original-version"), CONTENT);
            for (boolean terminal : new boolean[] {false, true}) {
                var start = QueryJournalIntentCodec.startCommitment(
                        draft.selector(), actor, target, terminal, deadline);
                for (var original : java.util.List.of(
                        QueryJournalIntentCodec.acknowledge(draft.selector(), actor, start, target, exact, terminal,
                                deadline),
                        QueryJournalIntentCodec.commit(draft.selector(), draft.owner(), terminal, deadline))) {
                    for (int mode : new int[] {8, 9}) {
                        f.service.mode = mode;
                        int writes = f.service.mutations.get();
                        int reads = f.service.resolutions.get();
                        var known = assertInstanceOf(QueryJournalAuthorityClient.Committed.class,
                                client.mutate(original, workflow(deadline)));
                        var sent = f.service.lastMutation;
                        var envelope = switch (original.action()) {
                            case 4 -> sent.getAck();
                            case 6 -> sent.getCommit();
                            case 9 -> sent.getAckTerminal();
                            case 11 -> sent.getCommitTerminal();
                            default -> throw new AssertionError("Unexpected receipt action");
                        };
                        IntentEnvelopeAssertions.assertEnvelope(envelope, original.action(),
                                original.canonicalOriginalBody(), original.intentSha256());
                        assertEquals(original.intentSha256(), known.receipt().getIntentSha256());
                        assertEquals(original.operationId(), known.receipt().getOperationId());
                        assertEquals(at(original.originalDeadline()), known.receipt().getOriginalDeadline());
                        assertEquals(writes + 1, f.service.mutations.get());
                        assertEquals(reads + 1, f.service.resolutions.get());
                    }
                }
            }
            var start = QueryJournalIntentCodec.start(draft.selector(), actor, false, deadline);
            int reads = f.service.resolutions.get();
            f.service.mode = 8;
            assertInstanceOf(QueryJournalAuthorityClient.Unavailable.class, client.mutate(start, workflow(deadline)));
            f.service.mode = 9;
            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class, () -> client.mutate(start, workflow(deadline)))
                            .getStatus().getCode());
            var commit = QueryJournalIntentCodec.commit(draft.selector(), draft.owner(), false, deadline);
            f.service.mode = 10;
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, assertInstanceOf(
                    QueryJournalAuthorityClient.Unavailable.class, client.mutate(commit, workflow(deadline))).reason());
            assertEquals(reads, f.service.resolutions.get());
            f.service.mode = 11;
            assertInstanceOf(QueryJournalAuthorityClient.Unavailable.class, client.mutate(commit, workflow(deadline)));
            f.service.mode = 12;
            assertEquals(Status.Code.DATA_LOSS,
                    assertThrows(StatusRuntimeException.class, () -> client.mutate(commit, workflow(deadline)))
                            .getStatus().getCode());
            assertEquals(reads + 2, f.service.resolutions.get());
            assertEquals(13, f.service.mutations.get());
        }
    }

    private static final class FixtureService extends QueryJournalServiceGrpc.QueryJournalServiceImplBase {
        private final AtomicInteger mutations = new AtomicInteger();
        private final AtomicInteger resolutions = new AtomicInteger();
        private QueryJournalMutationRequest lastMutation;
        private final QueryJournalIntentCodec.Draft draft = draft();
        private volatile QueryJournalAcceptanceObservation terminalEvidence;
        private String certificate;
        private String issuerCertificate;
        private int mode;

        private volatile ReadCurrentSourceActorResponse actorFailure;

        @Override
        public void readCurrentJournalProviderActor(ReadCurrentJournalProviderActorRequest request,
                StreamObserver<ReadCurrentSourceActorResponse> out) {
            if (actorFailure != null) {
                out.onNext(actorFailure);
                out.onCompleted();
                return;
            }
            Instant now = Instant.now().minusMillis(5);
            var route = request.getExecutionRoute();
            var root = route.toBuilder().setScopeId(ByteString.copyFromUtf8("system/root-directory/v1"));
            var actor = CurrentSourceActorObservation.newBuilder().setRoute(route).setRootRoute(root).setRegistryRoute(route)
                    .setApplied(log()).setObservedAt(at(now)).setExpiresAt(at(now.plusSeconds(4)))
                    .setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_QUERY_JOURNAL_PROVIDER)
                    .setCertificateSha256(bytes(certificate)).setEnrollmentRevision(3)
                    .setEnrollmentSha256(bytes("a1".repeat(32))).setPermanentProcessSha256(bytes("a2".repeat(32)));
            out.onNext(ReadCurrentSourceActorResponse.newBuilder().setObservation(actor).build());
            out.onCompleted();
        }

        @Override
        public void readQueryJournalTransfer(ReadQueryJournalTransferRequest request,
                StreamObserver<ReadQueryJournalTransferResponse> out) {
            Instant now = Instant.now().minusMillis(5);
            var reserve = QueryJournalIntentCodec.reserve(draft, now.plusSeconds(30));
            var policy = QueryJournalProviderPolicyObservation.newBuilder().setProvider(RootScopeArchivePolicy.Provider.S3)
                    .setProviderScopeSha256(bytes("05".repeat(32))).setExactKeyPrefix("journal")
                    .setSignerSha256(bytes("09".repeat(32))).setMaximumEventBytes(65536)
                    .setProviderPolicySha256(bytes("11".repeat(32))).setProviderAcceptanceSha256(bytes("12".repeat(32)));
            var value = QueryJournalTransferObservation.newBuilder().setExecutionRoute(request.getExecutionRoute())
                    .setApplied(log()).setObservedAt(at(now)).setObservationExpiresAt(at(now.plusSeconds(4)))
                    .setPrimaryRevision(8).setPurpose(request.getPurpose()).setPhaseValue(1)
                    .setQueryId(request.getQueryId()).setEventId(request.getEventId()).setTerminal(request.getTerminal())
                    .setOriginalDraftSha256(request.getOriginalDraftSha256()).setProviderPolicy(policy)
                    .setCanonicalOriginalReserveBody(mode == 1 ? ByteString.copyFromUtf8("changed")
                            : reserve.canonicalOriginalBody())
                    .setCanonicalImmutableTarget(ByteString.copyFrom(draft.target().canonicalBytes(65536)))
                    .setOriginalEventAcceptanceSha256(bytes(EVENT_ACCEPTANCE))
                    .setOriginalLiveValidThrough(at(now.plusSeconds(30)));
            if (mode == 13) value.setObservationExpiresAt(at(now).toBuilder().setNano(1_000_000_000));
            if (mode == 14) value.setOriginalLiveValidThrough(at(now).toBuilder().setEpochSecond(Long.MAX_VALUE));
            out.onNext(ReadQueryJournalTransferResponse.newBuilder().setObservation(value).build());
            out.onCompleted();
        }

        @Override
        public void readQueryJournalAcceptance(ReadQueryJournalAcceptanceRequest request,
                StreamObserver<ReadQueryJournalAcceptanceResponse> out) {
            Instant now = Instant.now().minusMillis(5);
            var expires = at(now.plusSeconds(4));
            var acceptance = acceptedEvent();
            long terminalTimestamp = mode >= 22 ? draft.timestampMillis() + 1 : now.toEpochMilli();
            ByteString body = mode >= 21 ? acceptedBody(terminalTimestamp) : acceptedBody();
            boolean byId = request.hasQueryId() || request.hasAuditQueryId();
            if (byId && (!request.getOriginalIdempotencyKeySha256().isEmpty()
                    || !request.getOriginalScopedRequestSha256().isEmpty())) {
                out.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                return;
            }
            var key = byId ? bytes(draft.idempotencySha256()) : request.getOriginalIdempotencyKeySha256();
            var fingerprint = byId
                    ? bytes(draft.requestFingerprint()) : request.getOriginalScopedRequestSha256();
            var claim = QueryJournalAcceptedFrameClaim.newBuilder().setSourceRoute(request.getSourceRoute())
                    .setExecutionRoute(request.getExecutionRoute()).setApplied(log()).setObservedAt(at(now))
                    .setExpiresAt(expires).setTenant(request.getTenant()).setPrincipal(request.getPrincipal())
                    .setQueryId(draft.owner().anchor().executionId()).setPrimaryRevision(8)
                    .setOriginalIdempotencyKeySha256(key)
                    .setOriginalScopedRequestSha256(fingerprint)
                    .setOriginalIssuer(actor(request.getSourceRoute(), issuerCertificate,
                            RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER, now))
                    .setIntendedProvider(actor(request.getExecutionRoute(), certificate,
                            RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_QUERY_JOURNAL_PROVIDER, now))
                    .setCanonicalAcceptedBodySha256(bytes(Sha256Digests.sha256Hex(body.toByteArray())))
                    .setAcceptedRefSha256(bytes(Sha256Digests.sha256Hex(acceptance.getCanonicalImmutableRef().toByteArray())))
                    .setSealedToken(ByteString.copyFromUtf8("fixture-opaque-token"));
            var selected = QueryJournalAcceptanceObservation.newBuilder().setSourceRoute(request.getSourceRoute())
                    .setExecutionRoute(request.getExecutionRoute()).setApplied(log()).setObservedAt(at(now))
                    .setObservationExpiresAt(expires).setPrimaryRevision(8).setTenant(request.getTenant())
                    .setPrincipal(request.getPrincipal()).setQueryId(draft.owner().anchor().executionId())
                    .setOriginalIdempotencyKeySha256(key)
                    .setOriginalScopedRequestSha256(fingerprint).setMaximumEventBytes(65536)
                    .setOriginalRetentionMs(draft.retentionMillis()).setExplicitKey(draft.explicitKey())
                    .setCanonicalOriginalAcceptedBody(body).setAccepted(acceptance).setFrameClaim(claim);
            if (mode == 17) selected.setOriginalIdempotencyKeySha256(bytes(draft.requestFingerprint()));
            if (mode == 18) selected.setFrameClaim(claim.setOriginalScopedRequestSha256(key));
            if (mode == 19 || mode == 20) selected.setExecutionRetired(mode == 20);
            if (mode >= 21) {
                var horizon = at(Instant.ofEpochMilli(terminalTimestamp + draft.retentionMillis()));
                byte[] reference = SourceCatalogIntentCodec.encode(stream -> ImmutableRootRefCodec.writeObject(stream,
                        new ObjectRef(draft.target().target().acknowledged("original-terminal"), CONTENT)));
                var terminal = QueryJournalTerminalEvent.newBuilder().setStateValue(1)
                        .setEventId(bytes("0000000000000001".repeat(2))).setTimestampMs(terminalTimestamp)
                        .setCanonicalImmutableRef(ByteString.copyFrom(reference));
                claim.setOriginalReplayValidThrough(horizon).setTerminalRefSha256(bytes(Sha256Digests.sha256Hex(reference)));
                claim.setTerminalAudit(mode == 23 != request.hasAuditQueryId());
                selected.setTerminal(terminal).setOriginalReplayValidThrough(horizon).setFrameClaim(claim);
                if (mode == 21 || mode == 24) selected.setExecutionRetired(true);
                if (mode >= 22) {
                    terminalEvidence = selected.build();
                }
            }
            out.onNext(ReadQueryJournalAcceptanceResponse.newBuilder().setObservation(selected).build());
            out.onCompleted();
        }

        @Override
        public void readQueryJournalAcceptedFrame(ReadQueryJournalAcceptedFrameRequest request,
                StreamObserver<ReadQueryJournalAcceptedFrameResponse> out) {
            var claim = request.getOriginalClaim();
            Instant now = Instant.now().minusMillis(5);
            var accepted = acceptedEvent();
            var value = QueryJournalAcceptedFrameObservation.newBuilder().setSourceRoute(claim.getSourceRoute())
                    .setExecutionRoute(claim.getExecutionRoute()).setApplied(log()).setObservedAt(at(now))
                    .setObservationExpiresAt(claim.getExpiresAt()).setPrimaryRevision(8).setAccepted(accepted)
                    .setCanonicalOriginalAcceptedBody(acceptedBody())
                    .setProviderPolicy(QueryJournalProviderPolicyObservation.newBuilder()
                            .setProvider(RootScopeArchivePolicy.Provider.S3).setProviderScopeSha256(bytes("05".repeat(32)))
                            .setExactKeyPrefix("journal").setSignerSha256(bytes("09".repeat(32)))
                            .setMaximumEventBytes(65536).setProviderPolicySha256(bytes("11".repeat(32)))
                            .setProviderAcceptanceSha256(bytes("12".repeat(32))));
            if (mode >= 22) {
                var evidence = terminalEvidence;
                value.setTerminal(evidence.getTerminal())
                        .setCanonicalOriginalAcceptedBody(evidence.getCanonicalOriginalAcceptedBody())
                        .setOriginalReplayValidThrough(evidence.getOriginalReplayValidThrough());
            }
            if (mode == 15) value.setObservationExpiresAt(at(now).toBuilder().setEpochSecond(Long.MAX_VALUE));
            if (mode == 16) value.setObservationExpiresAt(at(Instant.ofEpochSecond(
                    claim.getExpiresAt().getEpochSecond(), claim.getExpiresAt().getNano() + 1L)));
            if (mode == 5) value.setApplied(log().toBuilder().setTerm(9).setNodeId(9));
            if (mode == 6) value.setApplied(log().toBuilder().setTerm(0).setIndex(21));
            if (mode == 7) value.setApplied(log().toBuilder().setNodeId(0).setIndex(21));
            if (mode == 4) value.setAccepted(accepted.toBuilder().setTimestampMs(99));
            out.onNext(ReadQueryJournalAcceptedFrameResponse.newBuilder().setObservation(value).build());
            out.onCompleted();
        }

        private QueryJournalAcceptedEvent acceptedEvent() {
            try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
                ImmutableRootRefCodec.writeObject(out, new ObjectRef(
                        draft.target().target().acknowledged("original-accepted"), CONTENT));
                return QueryJournalAcceptedEvent.newBuilder().setEventId(bytes("08".repeat(16)))
                        .setTimestampMs(draft.timestampMillis()).setCanonicalImmutableRef(ByteString.copyFrom(bytes.toByteArray()))
                        .setOriginalEventAcceptanceSha256(bytes(EVENT_ACCEPTANCE)).build();
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }

        private ByteString acceptedBody() {
            return acceptedBody(null);
        }

        private ByteString acceptedBody(Long terminalTimestamp) {
            return acceptedBody(terminalTimestamp, draft.owner());
        }

        private ByteString acceptedBody(Long terminalTimestamp, SourceCatalogIntentCodec.DdlOwner historical) {
            return acceptedBody(terminalTimestamp, historical, Optional.empty());
        }

        private ByteString acceptedBody(Long terminalTimestamp, SourceCatalogIntentCodec.DdlOwner historical,
                Optional<String> statement) {
            return acceptedBody(terminalTimestamp, historical, statement, null);
        }

        private ByteString acceptedBody(Long terminalTimestamp, SourceCatalogIntentCodec.DdlOwner historical,
                Optional<String> statement, SourceCatalogIntentCodec.DdlOwner successor) {
            try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
                SourceCatalogIntentCodec.writeOwner(out, historical);
                SourceIssuerIntentCodec.writeOwner(out, draft.subject());
                out.write(HexFormat.of().parseHex(draft.idempotencySha256()));
                out.write(HexFormat.of().parseHex(draft.requestFingerprint()));
                out.write(HexFormat.of().parseHex(draft.admissionSha256()));
                out.writeBoolean(statement.isPresent());
                if (statement.isPresent()) out.write(HexFormat.of().parseHex(statement.orElseThrow()));
                out.writeBoolean(draft.explicitKey());
                out.writeLong(draft.retentionMillis());
                SourceIssuerIntentCodec.writeUuid(out, draft.eventId());
                out.writeLong(draft.timestampMillis());
                ImmutableRootRefCodec.writeObject(out, new ObjectRef(
                        draft.target().target().acknowledged("original-accepted"), CONTENT));
                out.write(HexFormat.of().parseHex(EVENT_ACCEPTANCE));
                out.writeByte(terminalTimestamp == null ? 0 : successor == null ? 1 : 2);
                if (terminalTimestamp != null) {
                    if (successor != null) SourceCatalogIntentCodec.writeOwner(out, successor);
                    out.writeByte(1);
                    SourceIssuerIntentCodec.writeUuid(out, new UUID(1, 1));
                    out.writeLong(terminalTimestamp);
                    ImmutableRootRefCodec.writeObject(out, new ObjectRef(
                            draft.target().target().acknowledged("original-terminal"), CONTENT));
                }
                return ByteString.copyFrom(bytes.toByteArray());
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }

        private static CurrentSourceActorObservation actor(ReadRoute route, String cert, RootEnrollmentRole role,
                Instant now) {
            return CurrentSourceActorObservation.newBuilder().setRoute(route)
                    .setRootRoute(route.toBuilder().setScopeId(ByteString.copyFromUtf8("system/root-directory/v1")))
                    .setRegistryRoute(route).setApplied(log()).setObservedAt(at(now)).setExpiresAt(at(now.plusSeconds(4)))
                    .setRole(role).setCertificateSha256(bytes(cert)).setEnrollmentRevision(3)
                    .setEnrollmentSha256(bytes("a1".repeat(32))).setPermanentProcessSha256(bytes("a2".repeat(32))).build();
        }

        @Override
        public void mutateQueryJournal(QueryJournalMutationRequest request,
                StreamObserver<QueryJournalMutationResponse> out) {
            int count = mutations.incrementAndGet();
            lastMutation = request;
            if (mode >= 8) {
                if (mode == 9) {
                    out.onError(Status.UNAVAILABLE.asRuntimeException());
                    return;
                }
                var reason = mode == 10 ? SourceAuthorityUnavailable.Reason.PERMISSION_DENIED
                        : SourceAuthorityUnavailable.Reason.UNAVAILABLE;
                out.onNext(QueryJournalMutationResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder().setReason(reason)).build());
                out.onCompleted();
                return;
            }
            var receipt = receipt(request, mode == 3 ? 4 : 3);
            if (mode == 2) receipt = receipt.toBuilder().setIntentSha256(bytes("44".repeat(32))).build();
            var response = QueryJournalMutationResponse.newBuilder();
            if (count == 1 && mode != 3) response.setEntered(QueryJournalEntered.newBuilder().setReceipt(receipt));
            else response.setReceipt(receipt);
            out.onNext(response.build());
            out.onCompleted();
        }

        @Override
        public void resolveQueryJournal(ResolveQueryJournalRequest request,
                StreamObserver<ResolveQueryJournalResponse> out) {
            resolutions.incrementAndGet();
            if (mode >= 8) {
                assertEquals(lastMutation, request.getOriginal());
                assertEquals(lastMutation.getAbsoluteDeadline(), request.getStatusDeadline());
                var response = ResolveQueryJournalResponse.newBuilder();
                if (mode == 11) {
                    response.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                            .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE));
                } else {
                    int action = switch (request.getOriginal().getActionCase()) {
                        case ACK -> 4;
                        case COMMIT -> 6;
                        case ACK_TERMINAL -> 9;
                        case COMMIT_TERMINAL -> 11;
                        default -> throw new AssertionError("Not a receipt-only action");
                    };
                    var known = receipt(request.getOriginal(), action).toBuilder();
                    if (mode == 12) known.setIntentSha256(bytes("44".repeat(32)));
                    response.setReceipt(known);
                }
                out.onNext(response.build());
            } else {
                out.onNext(ResolveQueryJournalResponse.newBuilder()
                        .setReceipt(receipt(request.getOriginal(), 3)).build());
            }
            out.onCompleted();
        }

        private QueryJournalMutationReceipt receipt(QueryJournalMutationRequest request, int action) {
            return QueryJournalMutationReceipt.newBuilder().setOperationId(request.getOperationId())
                    .setIntentSha256(request.getIntentSha256()).setOriginalDeadline(request.getAbsoluteDeadline())
                    .setAppliedRevision(9).setProgress(QueryJournalProgressOutcome.newBuilder().setActionValue(action)
                            .setQueryId(draft.owner().anchor().executionId())
                            .setEventId(bytes("08".repeat(16))).setPrimarySha256(bytes("13".repeat(32)))).build();
        }
    }

    private final class Fixture implements AutoCloseable {
        private final TestTlsAuthority authority;
        private final io.grpc.Server server;
        private final MetaClient client;
        private final MetaClient issuerClient;
        private final FixtureService service = new FixtureService();

        Fixture() throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var clientIdentity = authority.issue("journal-provider", "localhost", false);
            var issuerIdentity = authority.issue("authentication-issuer", "localhost", false);
            service.issuerCertificate = fingerprint(issuerIdentity.certificateChain());
            service.certificate = fingerprint(clientIdentity.certificateChain());
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .sslContext(ssl).addService(service).addService(new SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase() {
                        @Override
                        public void readCurrentSourceActor(ReadCurrentSourceActorRequest request,
                                StreamObserver<ReadCurrentSourceActorResponse> out) {
                            var selected = FixtureService.actor(request.getRoute(), service.issuerCertificate,
                                    RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER,
                                    Instant.now().minusMillis(5));
                            out.onNext(ReadCurrentSourceActorResponse.newBuilder().setObservation(selected).build());
                            out.onCompleted();
                        }
                    }).build().start();
            client = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                    new byte[]{1}, new byte[]{2},
                    authority.root(), clientIdentity.certificateChain(), clientIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain())));
            issuerClient = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost",
                    new byte[]{1},
                    new byte[]{2}, authority.root(), issuerIdentity.certificateChain(), issuerIdentity.privateKey(),
                    fingerprint(serverIdentity.certificateChain())));
        }

        @Override public void close() throws Exception {
            client.close();
            issuerClient.close();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            authority.close();
        }
    }

    private static QueryJournalIntentCodec.Draft draft() {
        var owner = new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor("query", "coord", "inc", 5,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(100)), "04".repeat(32), 6);
        var target = new TransferTarget(new ExactObjectRevision.Target(StorageType.S3, "05".repeat(32),
                "journal/" + Sha256Digests.sha256Hex("query") + "/"
                        + EVENT.toString().replace("-", "") + "/" + CONTENT + ".json", 42), CONTENT);
        return new QueryJournalIntentCodec.Draft(owner, new SourceIssuerIntentCodec.Owner("tenant", "writer"),
                "07".repeat(32), "09".repeat(32), "0a".repeat(32), Optional.empty(), true, 600_000,
                EVENT, 11_000, EVENT_ACCEPTANCE, target);
    }

    private static String fingerprint(Path path) throws Exception {
        try (var input = Files.newInputStream(path)) {
            return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded());
        }
    }

    private static ByteString bytes(String hex) { return ByteString.copyFrom(HexFormat.of().parseHex(hex)); }
    private static RaftLogId log() { return RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(20).build(); }
    private static MetaCallDeadline workflow(Instant deadline) {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(10));
    }
    private static AnchorInstant at(Instant instant) {
        return AnchorInstant.newBuilder().setEpochSecond(instant.getEpochSecond()).setNano(instant.getNano()).build();
    }
}
