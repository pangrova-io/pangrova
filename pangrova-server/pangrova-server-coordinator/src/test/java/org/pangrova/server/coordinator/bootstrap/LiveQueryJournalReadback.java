package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedRecord;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.HistoricalOwner;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.RetainedCondition;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.VerifiedAcceptance;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.VerifiedAcceptedFrame;
import org.pangrova.metastore.client.QueryJournalAuthorityClient;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EventFields;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalFields;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalState;
import org.pangrova.metastore.client.QueryJournalWrite;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.QueryJournalProviderPolicyObservation;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;
import org.pangrova.protocol.meta.v1.RootScopeArchivePolicy;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.JournalStorage;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;

import java.io.IOException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/** Reopen the exact original SQL acceptance using only observations made independently of its storage read. */
public record LiveQueryJournalReadback(ExecutionAnchor grant, JournalEventContext initial,
        JournalEventContext terminal, QueryOwnerEndpoint originalEndpoint, QueryTerminalOutcome outcome,
        List<ExactObjectRevision> versions, Optional<SourceIssuerIntentCodec.Session> selection,
        MetaQueryAudit audit, Optional<String> countQuery) {
    static final String KEY = "show-catalogs-original";
    static final String ALTER_KEY = "alter-lake";
    static final String ALTER = "ALTER CATALOG lake SET PROPERTIES ('client.note' = 'edition-two')";
    private static final Duration CALL = Duration.ofSeconds(5);
    private static final SourceIssuerIntentCodec.Owner SUBJECT =
            new SourceIssuerIntentCodec.Owner(LiveMetaQueryHost.TENANT, "lake-owner");

    public LiveQueryJournalReadback {
        versions = List.copyOf(versions);
    }

    static LiveQueryJournalReadback capture(QueryStateMachine local, SubmitQueryResponse receipt,
            List<ExactObjectRevision> versions, Optional<SourceIssuerIntentCodec.Session> selection) {
        String query = receipt.queryId();
        var accepted = local.journalEvent(QueryState.QUEUED, () -> {
            throw new AssertionError("The host never retained the accepted event");
        });
        var finished = local.journalEvent(QueryState.FINISHED, () -> {
            throw new AssertionError("The host never retained the terminal event");
        });
        assertEquals(query, local.journalGrant().executionId());
        assertEquals(query, accepted.queryId());
        assertEquals(query, finished.queryId());
        assertEquals(QueryState.QUEUED.name(), accepted.state());
        assertEquals(QueryState.FINISHED.name(), finished.state());
        assertEquals(receipt.ownerEndpoint(), accepted.acceptance().receipt().ownerEndpoint());
        assertEquals(local.journalGrant().ownerId(), receipt.ownerEndpoint().coordinatorId());
        assertEquals(local.journalGrant().ownerIncarnation(), receipt.ownerEndpoint().incarnation());
        var expected = selection.isPresent() ? ResultDisposition.NONE : ResultDisposition.UNAVAILABLE;
        assertEquals(new QueryTerminalOutcome(expected, null, null), finished.terminalOutcome());
        return new LiveQueryJournalReadback(local.journalGrant(), accepted.context(), finished.context(),
                receipt.ownerEndpoint(), finished.terminalOutcome(), versions, selection,
                MetaQueryAudit.capture(local.terminalAudit().orElseThrow(), SUBJECT, local.lineageStart(), finished),
                Optional.empty());
    }

    public record Journal(AcceptedRecord record, long revision, QueryJournalProviderPolicyObservation policy) {}

    public Journal verify(SourceIssuerAuthorityClient source, QueryJournalAuthorityClient reader,
            QueryJournalAuthorityClient storage, CurrentCoordinatorEnrollment enrollment, JournalStorage objects)
            throws IOException {
        assertEquals(versions, objects.versions());
        var deadline = MetaCallDeadline.absoluteAfter(CALL);
        var workflow = MetaCallDeadline.start(deadline, CALL);
        var issuerActor = source.currentIssuerActor(deadline, workflow);
        var providerActor = storage.currentProviderActor(deadline, workflow);
        String key = QueryRequestFingerprint.keyDigest(selection.isPresent() ? ALTER_KEY : KEY);
        var conflict = reader.readAcceptance(source, SUBJECT, key, fingerprint("SHOW SCHEMAS"), issuerActor,
                storage, providerActor, deadline, workflow);
        assertEquals(QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_CONFLICT,
                assertInstanceOf(RetainedCondition.class, conflict, conflict::toString).condition());
        String scoped = fingerprint(selection.isPresent() ? ALTER : "SHOW CATALOGS");
        var result = reader.readAcceptance(source, SUBJECT, key, scoped, issuerActor, storage, providerActor,
                deadline, workflow);
        var proof = assertInstanceOf(VerifiedAcceptance.class, result, result::toString);
        proof.requireLive(workflow);
        if (selection.isPresent()) {
            var history = reader.readQueryHistory(source, SUBJECT, grant.executionId(), issuerActor, storage,
                    providerActor, deadline, workflow);
            var byId = assertInstanceOf(VerifiedAcceptance.class, history, history::toString);
            byId.requireLive(workflow);
            assertEquals(proof.record(), byId.record());
            assertEquals(Optional.of(true), byId.executionRetired(workflow));
        }
        var read = storage.redeemAcceptedFrame(proof, providerActor, deadline, workflow);
        var frame = assertInstanceOf(VerifiedAcceptedFrame.class, read, read::toString);
        frame.requireLive(workflow);
        var policy = frame.observation().getProviderPolicy();
        assertEquals(RootScopeArchivePolicy.Provider.S3, policy.getProvider());
        assertEquals(objects.location().baseKey(), policy.getExactKeyPrefix());
        assertEquals(objects.location().revisionScopeSha256(),
                HexFormat.of().formatHex(policy.getProviderScopeSha256().toByteArray()));
        assertThat(frame.observation().getPrimaryRevision()).isPositive();
        var identity = enrollment.getIdentity();
        assertEquals(grant.ownerId(), identity.getCoordinatorId());
        assertEquals(grant.ownerIncarnation(), identity.getIncarnation());
        var owner = new DdlOwner(grant, HexFormat.of().formatHex(enrollment.getCertificateSha256().toByteArray()),
                enrollment.getEnrollmentRevision());
        var record = proof.record();
        assertEquals(new HistoricalOwner(grant.executionId(), grant.ownerId(), grant.ownerIncarnation(),
                grant.fencingToken(), owner.coordinatorCertificate(), owner.enrollmentRevision()), record.owner());
        assertEquals(SUBJECT, record.subject());
        assertEquals(key, record.originalKeySha256());
        assertEquals(scoped, record.originalScopedRequestSha256());
        assertThat(record.explicitKey()).isTrue();
        assertThat(record.assignmentStatementSha256()).isEmpty();
        assertEquals(QueryAcceptance.DEFAULT_RETENTION_MS, record.retentionMillis());
        var first = record.accepted();
        var last = record.terminal().orElseThrow();
        assertEquals(initial.eventId(), first.eventId());
        assertEquals(initial.timestampMs(), first.timestampMillis());
        assertEquals(terminal.eventId(), last.eventId());
        assertEquals(terminal.timestampMs(), last.timestampMillis());
        assertEquals(TerminalState.FINISHED.tag(), last.state());
        String original = QueryJournalIntentCodec.eventAcceptanceSha256(record.sqlAdmissionSha256(), first.eventId());
        assertEquals(original, first.acceptanceSha256());
        var accepted = new EventFields(owner, SUBJECT, key, scoped, record.sqlAdmissionSha256(), Optional.empty(),
                true, QueryAcceptance.DEFAULT_RETENTION_MS, initial.eventId(), initial.timestampMs(), original);
        var finished = new TerminalFields(owner, TerminalState.FINISHED, terminal.eventId(), terminal.timestampMs(),
                original);
        requireOriginal(objects, frame, workflow, accepted.eventId(), first.reference(),
                MetaQueryReceiptFrame.initial(accepted, originalEndpoint.routeTicket()));
        requireOriginal(objects, frame, workflow, finished.eventId(), last.reference(),
                MetaQueryReceiptFrame.forPublication(finished, outcome, audit,
                        Math.toIntExact(policy.getMaximumEventBytes())));
        frame.requireLive(workflow);
        assertEquals(versions, objects.versions());
        if (countQuery.isPresent()) verifyDataset(source, reader, storage, objects, countQuery.orElseThrow());
        return new Journal(record, frame.observation().getPrimaryRevision(), policy);
    }

    /** Read by the original execution ID both before and after restart, never by a new write. */
    public static Optional<QueryJournalWrite> verifyWrite(SourceIssuerAuthorityClient source,
            QueryJournalAuthorityClient reader, QueryJournalAuthorityClient provider,
            LiveMetaQueryHost.Routes routes, String execution) throws Exception {
        var deadline = MetaCallDeadline.absoluteAfter(CALL);
        var workflow = MetaCallDeadline.start(deadline, CALL);
        var actor = provider.currentProviderActor(deadline, workflow);
        var history = reader.readQueryHistory(source, SUBJECT, execution, source.currentIssuerActor(deadline, workflow),
                provider, actor, deadline, workflow);
        var accepted = assertInstanceOf(VerifiedAcceptance.class, history);
        assertEquals(SUBJECT, accepted.record().subject());
        assertEquals(execution, accepted.record().owner().queryId());
        assertEquals(Optional.of(true), accepted.executionRetired(workflow));
        var frames = assertInstanceOf(VerifiedAcceptedFrame.class,
                provider.redeemAcceptedFrame(accepted, actor, deadline, workflow));
        assertEquals(accepted.record(), frames.record());
        var disposition = accepted.record().terminal().orElseThrow().state();
        var receipt = accepted.committedWrite(workflow);
        var originals = frames.committedWriteOriginals(workflow);
        if (routes.write() == LiveMetaQueryHost.QualityWrite.ERROR) {
            assertEquals(TerminalState.FAILED.tag(), disposition);
            assertThat(receipt).isEmpty();
            assertThat(originals).isEmpty();
            assertThat(frames.observation().hasWriteFrames()).isFalse();
            return Optional.empty();
        }
        assertEquals(LiveStreamAppend.ENABLED || LiveMetaQueryHost.GENERATED_APPEND || LiveMetaQueryHost.MATERIALIZATION_REFRESH
                ? LiveMetaQueryHost.QualityWrite.NONE : LiveMetaQueryHost.QualityWrite.WARNING, routes.write());
        assertEquals(TerminalState.FINISHED.tag(), disposition);
        assertThat(receipt).isPresent();
        var exact = originals.orElseThrow();
        try (var accessor = routes.newProvider().get()) {
            var transfer = new MetaQueryJournalTransfer(provider, provider, call -> call.requireLive(),
                    call -> call.requireLive(), routes.location(), accessor, CALL);
            Runnable current = () -> provider.requireProviderActor(actor, workflow);
            var redo = transfer.readWrite(frames, exact.redo(), workflow, current);
            var proposal = transfer.readWrite(frames, exact.proposal(), workflow, current);
            MetaWriteFrame.requireOriginals(frames.record(), exact, redo, proposal);
            redo[redo.length - 1] ^= 1;
            assertThatThrownBy(() -> MetaWriteFrame.requireOriginals(frames.record(), exact, redo, proposal))
                    .isInstanceOf(IllegalArgumentException.class);
            redo[redo.length - 1] ^= 1;
            proposal[proposal.length - 1] ^= 1;
            assertThatThrownBy(() -> MetaWriteFrame.requireOriginals(frames.record(), exact, redo, proposal))
                    .isInstanceOf(io.grpc.StatusRuntimeException.class).hasMessageContaining("DATA_LOSS");
        }
        return receipt;
    }

    private void verifyDataset(SourceIssuerAuthorityClient source, QueryJournalAuthorityClient reader,
            QueryJournalAuthorityClient storage, JournalStorage objects, String id) throws IOException {
        var deadline = MetaCallDeadline.absoluteAfter(CALL);
        var workflow = MetaCallDeadline.start(deadline, CALL);
        var issuer = source.currentIssuerActor(deadline, workflow);
        var provider = storage.currentProviderActor(deadline, workflow);
        var selected = reader.readQueryHistory(source, SUBJECT, id, issuer, storage, provider, deadline, workflow);
        var accepted = assertInstanceOf(VerifiedAcceptance.class, selected, selected::toString);
        assertEquals(Optional.of(true), accepted.executionRetired(workflow));
        var redeemed = storage.redeemAcceptedFrame(accepted, provider, deadline, workflow);
        var frame = assertInstanceOf(VerifiedAcceptedFrame.class, redeemed, redeemed::toString);
        var record = frame.record();
        assertEquals(id, record.owner().queryId());
        assertEquals(SUBJECT, record.subject());
        var last = record.terminal().orElseThrow();
        assertEquals(TerminalState.FINISHED.tag(), last.state());
        var location = objects.location();
        var ref = last.reference();
        var target = QueryJournalIntentCodec.providerTarget(location.baseKey(), location.revisionScopeSha256(),
                location.profile().type(), id, last.eventId(), ref);
        target.requireMatches(ref, frame.observation().getProviderPolicy().getMaximumEventBytes());
        assertThat(versions).containsOnlyOnce(ref.revision());
        var content = objects.readExact().apply(ref.revision(), Duration.ofNanos(frame.remainingNanos(workflow)));
        assertEquals(ref.contentSha256(), Sha256Digests.sha256Hex(content));
        var verified = MetaQueryReceiptFrame.readTerminal(content, QueryJournalIntentCodec.terminalBytes(record));
        var facts = verified.audit().orElseThrow();
        assertEquals("SELECT COUNT(*) FROM lake.sales.orders", facts.sql());
        assertThat(facts.lineage().datasets().inputs()).singleElement().satisfies(input -> {
            assertEquals("lake.sales.orders", input.name());
            assertEquals("iceberg", input.sourceSnapshot().connectorId());
            assertThat(input.sourceSnapshot().identity()).isNotBlank();
        });
        assertThat(facts.lineage().datasets().outputs()).isEmpty();
        frame.requireLive(workflow);
    }

    private String fingerprint(String sql) {
        SourceIssuerIntentCodec.QueryOrigin origin = selection.isPresent()
                ? selection.orElseThrow() : new SourceIssuerIntentCodec.Ordinary();
        return SourceIssuerIntentCodec.scopedRequestCommitment(SUBJECT, origin,
                QueryRequestFingerprint.request(new SubmitQueryRequest(sql, Map.of())));
    }

    private void requireOriginal(JournalStorage objects, VerifiedAcceptedFrame frame, MetaCallDeadline workflow,
            UUID eventId, TransferObject reference, byte[] content) {
        var location = objects.location();
        var target = QueryJournalIntentCodec.providerTarget(location.baseKey(), location.revisionScopeSha256(),
                location.profile().type(), grant.executionId(), eventId, content);
        target.requireMatches(reference, frame.observation().getProviderPolicy().getMaximumEventBytes());
        var revision = reference.revision();
        assertThat(versions).containsOnlyOnce(revision);
        frame.requireLive(workflow);
        var bytes = objects.readExact().apply(revision, Duration.ofNanos(frame.remainingNanos(workflow)));
        frame.requireLive(workflow);
        assertEquals(reference.contentSha256(), Sha256Digests.sha256Hex(bytes));
        assertArrayEquals(content, bytes);
    }
}
