package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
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
    private final String queryId;
    private final String acceptance;
    private final String fingerprint;
    private final UUID table;
    private final String metadata;
    private final long expectedHead;
    private final long committedHead;
    private final long namespace;
    private final ByteString operation;
    private final ByteString intentDigest;
    private final Instant deadline;

    QueryJournalWrite(QueryJournalAcceptanceObservation selected, AcceptedRecord accepted) {
        var write = selected.getWriteCommit();
        if (!write.hasCommittedAt() || !write.hasAbsoluteDeadline()
                || !write.hasExpectedHeadRevision() || !write.hasCommittedHeadRevision()
                || !write.hasNamespaceRevision() || write.getNamespaceRevision() <= 0
                || write.getOperationId().isEmpty() || write.getOperationId().size() > 128
                || write.getTableUuid().size() != 16 || write.getExpectedHeadRevision() <= 0
                || !SourceAuthorityChecks.nextRevision(write.getExpectedHeadRevision(),
                        write.getCommittedHeadRevision())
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
        metadata = digest(write.getMetadataLocationSha256());
        expectedHead = write.getExpectedHeadRevision();
        committedHead = write.getCommittedHeadRevision();
        namespace = write.getNamespaceRevision();
        operation = MetaWireCodec.snapshot(write.getOperationId());
        SourceAuthorityChecks.requireNonzeroDigest(write.getIntentSha256().toByteArray(), "source intent digest");
        intentDigest = MetaWireCodec.snapshot(write.getIntentSha256());
        deadline = MetaWireCodec.decodeInstant(write.getAbsoluteDeadline());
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
        if (kind != org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_MANAGED_ICEBERG_VALUE
                || !operation.equals(ByteString.copyFrom(operationId)) || !deadline.equals(originalDeadline)
                || !intentDigest.equals(SourcePublicationIntentCodec.command(kind, operation, body, deadline)
                        .intentSha256())) {
            throw invalid("Write proposal differs from the committed original");
        }
    }

    public String commitFingerprint() {
        return fingerprint;
    }

    /** Validate the complete original command, including its historical certificate, without resubmitting it. */
    public ManagedIcebergCatalogAuthorityClient.Receipt requireOriginal(Intent intent,
            ByteString operationId, Instant absoluteDeadline) {
        if (!(intent.action() instanceof CommitTable commit) || commit.permit().isEmpty()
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
