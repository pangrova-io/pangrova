package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.protocol.meta.v1.QueryJournalWriteCommit;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.CommitTable;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.Intent;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedRecord;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptanceObservation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.time.Instant;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.digest;
import static org.pangrova.metastore.client.SourceAuthorityChecks.digestMatches;
import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** The historical source CAS selected with its original accepted query and receipt. */
@Internal
public final class QueryJournalWrite {
    private final AcceptedRecord record;
    private final String queryId;
    private final String acceptance;
    private final String fingerprint;
    private final UUID table;
    private final SourceIntentKind kind;
    private final String metadata;
    private final long expectedHead;
    private final long committedHead;
    private final long namespace;
    private final ByteString operation;
    private final ByteString intentDigest;
    private final Instant deadline;

    QueryJournalWrite(QueryJournalAcceptanceObservation selected, AcceptedRecord accepted) {
        record = accepted;
        var write = selected.getWriteCommit();
        kind = write.getSourceKind();
        if (!write.hasCommittedAt() || !write.hasAbsoluteDeadline()
                || !write.hasExpectedHeadRevision() || !write.hasCommittedHeadRevision()
                || !validProjection(write)
                || write.getOperationId().isEmpty() || write.getOperationId().size() > 128
                || write.getTableUuid().size() != 16 || write.getExpectedHeadRevision() <= 0
                || write.getCommittedAt().getIndex() <= 0
                || Long.compareUnsigned(write.getCommittedAt().getIndex(), selected.getPrimaryRevision()) > 0
                || !MetaWireCodec.covers(write.getCommittedAt(), selected.getApplied())
                || accepted.terminal().filter(event ->
                        event.state() != QueryJournalIntentCodec.TerminalState.FINISHED.tag()
                        || write.getCommittedAt().getIndex() == selected.getPrimaryRevision()).isPresent()
                || accepted.assignmentStatementSha256().isPresent()
                || !digestMatches(accepted.accepted().acceptanceSha256(), write.getAcceptanceSha256())) {
            throw invalid("Invalid guarded write receipt at the selected query revision");
        }
        var id = write.getTableUuid().asReadOnlyByteBuffer();
        table = new UUID(id.getLong(), id.getLong());
        if (table.equals(new UUID(0, 0))) throw invalid("Zero table UUID in guarded write receipt");
        queryId = accepted.owner().queryId();
        acceptance = accepted.accepted().acceptanceSha256();
        fingerprint = digest(write.getCommitFingerprint());
        metadata = digest(kind == SourceIntentKind.SOURCE_INTENT_KIND_MANAGED_ICEBERG
                ? write.getMetadataLocationSha256() : write.getPublicationSha256());
        expectedHead = write.getExpectedHeadRevision();
        committedHead = write.getCommittedHeadRevision();
        namespace = write.getNamespaceRevision();
        operation = MetaWireCodec.snapshot(write.getOperationId());
        SourceAuthorityChecks.requireNonzeroDigest(write.getIntentSha256().toByteArray(), "source intent digest");
        intentDigest = MetaWireCodec.snapshot(write.getIntentSha256());
        deadline = MetaWireCodec.decodeInstant(write.getAbsoluteDeadline());
    }

    private static boolean validProjection(QueryJournalWriteCommit write) {
        var next = !write.getEmptyAppend() && SourceAuthorityChecks.nextRevision(write.getExpectedHeadRevision(),
                write.getCommittedHeadRevision());
        boolean nativeProof = !write.hasNamespaceRevision() && write.getMetadataLocationSha256().isEmpty()
                && write.getPublicationSha256().size() == 32;
        return switch (write.getSourceKind()) {
            case SOURCE_INTENT_KIND_MANAGED_ICEBERG -> next && write.hasNamespaceRevision()
                    && write.getNamespaceRevision() > 0 && write.getPublicationSha256().isEmpty();
            case SOURCE_INTENT_KIND_EVENT_SLOT -> nativeProof && !write.getEmptyAppend()
                    && write.getCommittedHeadRevision() == write.getExpectedHeadRevision();
            case SOURCE_INTENT_KIND_ACCEPT -> next && nativeProof && write.getExpectedHeadRevision() == 1;
            case SOURCE_INTENT_KIND_LANCE_ORDINARY_SLOT -> next && nativeProof;
            case SOURCE_INTENT_KIND_PAIMON_PUBLICATION -> nativeProof
                    && (write.getEmptyAppend()
                        ? write.getCommittedHeadRevision() == write.getExpectedHeadRevision()
                        : write.getCommittedHeadRevision() == write.getCommittedAt().getIndex());
            default -> false;
        };
    }

    public record Frame(UUID eventId, TransferObject reference, ByteString canonicalEvent) {}

    public record Originals(Frame redo, Frame proposal, QueryJournalWrite receipt) {}

    Originals originals(AcceptedRecord record, org.pangrova.protocol.meta.v1.QueryJournalWriteFrames proof,
            long maximum) throws IOException {
        var redo = frame(record, proof.getRedoEventId(), proof.getCanonicalRedoRef(), maximum, Optional.empty());
        var proposal = frame(record, proof.getProposalEventId(), proof.getCanonicalProposalRef(),
                maximum, Optional.of(digest(intentDigest)));
        if (redo.eventId().equals(proposal.eventId()) || redo.reference().equals(proposal.reference())) {
            throw invalid("Write originals share a reservation");
        }
        return new Originals(redo, proposal, this);
    }

    private Frame frame(AcceptedRecord record, ByteString id, ByteString reference, long maximum,
            Optional<String> proposal) throws IOException {
        if (id.size() != 16) throw invalid("Missing original write event");
        var value = id.asReadOnlyByteBuffer();
        var event = new UUID(value.getLong(), value.getLong());
        if (event.equals(new UUID(0, 0)) || event.equals(record.accepted().eventId())
                || record.terminal().filter(t -> event.equals(t.eventId())).isPresent()) {
            throw invalid("Write event differs from its original reservation");
        }
        return new Frame(event, TransferObject.decode(reference.toByteArray(), maximum),
                ByteString.copyFrom(QueryJournalIntentCodec.publicationBytes(record, event, fingerprint, proposal)));
    }

    /** Recompute the retained command digest without an SDK or live coordinator identity. */
    public void requireProposal(int kind, byte[] operationId, Instant originalDeadline, byte[] body) {
        originalJoin(kind, operationId, originalDeadline, body);
    }

    /** The SDK invocation, original winner order and both positive provider ACKs committed by this exact query. */
    public record LanceJoin(String invocation, String requestSha256, String worker, String endpoint,
            String domain, String incarnation, long baseVersion, long rows, java.util.List<LanceWinner> winners,
            String joinedSha256, TransferObject transaction, TransferObject manifest) {
        public LanceJoin { winners = java.util.List.copyOf(winners); }
    }

    public record LanceWinner(String admissionSha256, long rows, String transactionSha256) {}

    /** Only a verified original ordinary slot can yield this positive; no current head or SDK replay is involved. */
    public Optional<LanceJoin> originalJoin(int kind, byte[] operationId, Instant originalDeadline, byte[] body) {
        if (kind != this.kind.getNumber()
                || !operation.equals(ByteString.copyFrom(operationId)) || !deadline.equals(originalDeadline)
                || !intentDigest.equals(SourcePublicationIntentCodec.command(kind, operation, body, deadline)
                        .intentSha256())) {
            throw invalid("Write proposal differs from the committed original");
        }
        if (this.kind == SourceIntentKind.SOURCE_INTENT_KIND_LANCE_ORDINARY_SLOT) {
            return Optional.of(new LancePublicationReceipt(record, fingerprint, table, expectedHead, metadata)
                    .require(operationId, body));
        }
        return Optional.empty();
    }

    /** Historical source CAS, as committed at this query's verified journal observation, not today's table head. */
    public record Head(SourceIntentKind sourceKind, UUID table, long expectedRevision, long committedRevision) {}

    public Head committedSourceHead() {
        return new Head(kind, table, expectedHead, committedHead);
    }

    /** Exact digest carried by the committed original source receipt, not the current head. */
    public String committedPublicationSha256() {
        return metadata;
    }

    public String commitFingerprint() {
        return fingerprint;
    }

    /** Validate the complete original command, including its historical certificate, without resubmitting it. */
    public ManagedIcebergCatalogAuthorityClient.Receipt requireOriginal(Intent intent,
            ByteString operationId, Instant absoluteDeadline) {
        if (kind != SourceIntentKind.SOURCE_INTENT_KIND_MANAGED_ICEBERG
                || !(intent.action() instanceof CommitTable commit) || commit.permit().isEmpty()
                || !operation.equals(operationId) || !deadline.equals(absoluteDeadline)) {
            throw invalid("Guarded table write belongs to a different proposal");
        }
        var original = commit.permit().orElseThrow().original();
        if (!queryId.equals(original.owner().anchor().executionId())
                || !acceptance.equals(original.acceptanceSha256()) || !fingerprint.equals(original.commitFingerprint())
                || !table.equals(commit.tableUuid()) || expectedHead != commit.expectedHeadRevision()
                || !metadata.equals(Sha256Digests.sha256Hex(
                        commit.nextMetadataLocation().getBytes(StandardCharsets.UTF_8)))
                || !intentDigest.equals(ManagedIcebergCatalogIntentCodec.original(
                        intent, operation, deadline).intentSha256())) {
            throw invalid("Guarded write differs from the retained source command");
        }
        return new ManagedIcebergCatalogAuthorityClient.Receipt(
                namespace, committedHead, commit.nextMetadataLocation());
    }
}
