package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedRecord;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.HistoricalOwner;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.IntentEnvelope;
import org.pangrova.protocol.meta.v1.QueryJournalAction;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Sole canonical original compact query journal action body; no accepted actor, clock, or provider I/O. */
@Internal
public final class QueryJournalIntentCodec {
    private static final byte[] OP_DOMAIN = ascii("PANGROVA-META-QUERY-JOURNAL-ACTION-V17\0");
    private static final byte[] INTENT_DOMAIN = ascii("PANGROVA-META-QUERY-JOURNAL-INTENT-V17\0");
    private static final byte[] DRAFT_DOMAIN = ascii("PANGROVA-QUERY-JOURNAL-DRAFT-V17\0");
    private static final byte[] TERMINAL_DOMAIN = ascii("PANGROVA-QUERY-JOURNAL-TERMINAL-DRAFT-V17\0");
    private static final byte[] START_DOMAIN = ascii("PANGROVA-QUERY-JOURNAL-START-V17\0");
    private static final long MAX_OBJECT_BYTES = Long.MAX_VALUE;
    private static final int MAX_KEY_PREFIX_BYTES = 800;
    private static final int TERMINAL_COMMIT = 11;
    private static final int WRITE_RESERVE = 12;
    private static final byte[] WRITE_DOMAIN = ascii("PANGROVA-QUERY-JOURNAL-WRITE-DRAFT-V17\0");

    private QueryJournalIntentCodec() {}

    public record Draft(SourceCatalogIntentCodec.DdlOwner owner, SourceIssuerIntentCodec.Owner subject,
            String idempotencySha256, String requestFingerprint, String admissionSha256,
            Optional<String> assignmentStatementSha256, boolean explicitKey, long retentionMillis,
            UUID eventId, long timestampMillis, String acceptanceSha256, TransferTarget target) {
        public Draft {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(subject);
            Objects.requireNonNull(target);
            Objects.requireNonNull(assignmentStatementSha256);
            digestBytes(idempotencySha256);
            digestBytes(requestFingerprint);
            digestBytes(admissionSha256);
            digestBytes(acceptanceSha256);
            assignmentStatementSha256.ifPresent(SourceCatalogIntentCodec::digestBytes);
            requireEvent(eventId);
            if (timestampMillis < 0 || retentionMillis <= 0) throw invalid();
        }
        public Selector selector() {
            return new Selector(owner.anchor().executionId(), eventId, HexFormat.of().formatHex(
                    hash(DRAFT_DOMAIN, encode(out -> writeDraft(out, this)))));
        }
    }

    public enum TerminalState {
        FINISHED(1), FAILED(2), CANCELLED(3);

        private final int tag;

        TerminalState(int tag) {
            this.tag = tag;
        }

        public int tag() {
            return tag;
        }
    }

    public record TerminalDraft(SourceCatalogIntentCodec.DdlOwner owner, TerminalState state, UUID eventId,
            long timestampMillis, TransferTarget target) {
        public TerminalDraft {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(state);
            Objects.requireNonNull(target);
            requireEvent(eventId);
            if (timestampMillis < 0) throw invalid();
        }
        public Selector selector() {
            return new Selector(owner.anchor().executionId(), eventId, HexFormat.of().formatHex(
                    hash(TERMINAL_DOMAIN, encode(out -> writeTerminal(out, this)))));
        }
    }

    public record Selector(String queryId, UUID eventId, String draftSha256) {
        public Selector {
            requireEvent(eventId);
            digestBytes(draftSha256);
            AnchorIdentity.requireOrdinaryExecution(queryId);
        }
    }

    /** The event type selects all five original actions, including the single-use START. */
    public sealed interface ProviderEvent permits EventFields, TerminalFields, WriteFields {
        SourceCatalogIntentCodec.DdlOwner owner();
        UUID eventId();
        String acceptanceSha256();
        byte[] canonicalBytes();
        EncodedJournalIntent reserve(TransferTarget target, Instant deadline);

        default boolean terminal() {
            return this instanceof TerminalFields;
        }
    }

    /**
     * Canonical provider event bytes before the immutable target is chosen.
     * The target's content digest is the SHA-256 of these exact bytes, so the
     * body cannot contain the target without a circular digest.
     */
    public record EventFields(SourceCatalogIntentCodec.DdlOwner owner, SourceIssuerIntentCodec.Owner subject,
            String idempotencySha256, String requestFingerprint, String admissionSha256,
            Optional<String> assignmentStatementSha256, boolean explicitKey, long retentionMillis,
            UUID eventId, long timestampMillis, String acceptanceSha256) implements ProviderEvent {
        public EventFields {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(subject);
            digestBytes(idempotencySha256);
            digestBytes(requestFingerprint);
            digestBytes(admissionSha256);
            Objects.requireNonNull(assignmentStatementSha256);
            assignmentStatementSha256.ifPresent(SourceCatalogIntentCodec::digestBytes);
            requireEvent(eventId);
            if (timestampMillis < 0 || retentionMillis <= 0) throw invalid();
            digestBytes(acceptanceSha256);
        }

        /** Exact canonical body stored by the dedicated journal provider, never a target or credential. */
        @Override
        public byte[] canonicalBytes() {
            return encode(this::write);
        }

        private void write(DataOutputStream out) throws IOException {
            SourceCatalogIntentCodec.writeOwner(out, owner);
            new AcceptedPayload(subject, idempotencySha256, requestFingerprint, admissionSha256,
                    assignmentStatementSha256, explicitKey, retentionMillis, eventId, timestampMillis,
                    acceptanceSha256).write(out);
        }

        @Override
        public EncodedJournalIntent reserve(TransferTarget target, Instant deadline) {
            return QueryJournalIntentCodec.reserve(withTarget(target), deadline);
        }

        public Draft withTarget(TransferTarget target) {
            return new Draft(owner, subject, idempotencySha256, requestFingerprint, admissionSha256,
                    assignmentStatementSha256, explicitKey, retentionMillis, eventId, timestampMillis,
                    acceptanceSha256, target);
        }
    }

    /**
     * A terminal transfer must prove the original accepted event's commitment. The commitment
     * comes from that earlier event and is checked separately from the terminal draft bytes.
     */
    public record TerminalFields(SourceCatalogIntentCodec.DdlOwner owner, TerminalState state,
            UUID eventId, long timestampMillis, String acceptanceSha256) implements ProviderEvent {
        public TerminalFields {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(state);
            requireEvent(eventId);
            if (timestampMillis < 0) throw invalid();
            digestBytes(acceptanceSha256);
        }

        @Override
        public byte[] canonicalBytes() {
            return encode(out -> writeTerminalFields(out, owner, state, eventId, timestampMillis));
        }

        @Override
        public EncodedJournalIntent reserve(TransferTarget target, Instant deadline) {
            return reserveTerminal(new TerminalDraft(owner, state, eventId, timestampMillis, target), deadline);
        }
    }

    /** Redo first, then one candidate bound to an exact source proposal. */
    public record WriteFields(SourceCatalogIntentCodec.DdlOwner owner, UUID eventId, String acceptanceSha256,
            String commitFingerprint, Optional<String> sourceIntentSha256) implements ProviderEvent {
        public WriteFields {
            Objects.requireNonNull(owner);
            requireEvent(eventId);
            digestBytes(acceptanceSha256);
            digestBytes(commitFingerprint);
            sourceIntentSha256.ifPresent(SourceCatalogIntentCodec::digestBytes);
        }

        @Override
        public byte[] canonicalBytes() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                writePublication(out, eventId, acceptanceSha256, commitFingerprint, sourceIntentSha256);
            });
        }

        @Override
        public EncodedJournalIntent reserve(TransferTarget target, Instant deadline) {
            byte[] draft = encode(out -> {
                out.write(canonicalBytes());
                out.write(target.canonicalBytes(MAX_OBJECT_BYTES));
            });
            String sha = HexFormat.of().formatHex(hash(WRITE_DOMAIN, draft));
            var selector = new Selector(owner.anchor().executionId(), eventId, sha);
            return action(WRITE_RESERVE, selector, deadline, out -> out.write(draft));
        }
    }

    /** Deterministic accepted-event semantic digest; nonzero and bound to its original admission event. */
    public static String eventAcceptanceSha256(String admissionSha256, UUID eventId) {
        digestBytes(admissionSha256);
        requireEvent(eventId);
        return HexFormat.of().formatHex(hash(ascii("PANGROVA-META-QUERY-JOURNAL-ACCEPTED-EVENT-V17\0"), encode(out -> {
            out.write(digestBytes(admissionSha256));
            SourceIssuerIntentCodec.writeUuid(out, eventId);
        })));
    }

    /** Exact query journal provider object target for one canonical event body. */
    public static TransferTarget providerTarget(String keyPrefix, String scopeSha256,
            StorageType provider, String queryId, UUID eventId, byte[] content) {
        Objects.requireNonNull(content);
        return providerTarget(keyPrefix, scopeSha256, provider, queryId, eventId, content.length,
                Sha256Digests.sha256Hex(content));
    }

    /** Derive the expected target from policy and event identity, never the supplied object's path. */
    public static TransferTarget providerTarget(String keyPrefix, String scopeSha256,
            StorageType provider, String queryId, UUID eventId, TransferObject original) {
        Objects.requireNonNull(original);
        return providerTarget(keyPrefix, scopeSha256, provider, queryId, eventId, original.revision().sizeBytes(),
                original.contentSha256());
    }

    private static TransferTarget providerTarget(String keyPrefix, String scopeSha256, StorageType provider,
            String queryId, UUID eventId, long contentLength, String contentDigest) {
        AnchorIdentity.requireOrdinaryExecution(queryId);
        requireEvent(eventId);
        digestBytes(scopeSha256);
        Objects.requireNonNull(provider);
        if (keyPrefix == null || keyPrefix.isEmpty() || keyPrefix.length() > MAX_KEY_PREFIX_BYTES
                || java.util.Arrays.stream(keyPrefix.split("/", -1))
                    .anyMatch(part -> part.isEmpty() || part.equals(".") || part.equals(".."))
                || !keyPrefix.matches("[A-Za-z0-9/_.=-]+")) {
            throw invalid();
        }
        String queryDigest = Sha256Digests.sha256Hex(
                queryId.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        String event = eventId.toString().replace("-", "");
        String objectKey = keyPrefix + "/" + queryDigest + "/" + event + "/" + contentDigest + ".json";
        return new TransferTarget(new org.pangrova.common.file.ExactObjectRevision.Target(
                provider, scopeSha256, objectKey, contentLength), contentDigest);
    }

    public record ProviderActor(String certificateSha256, long enrollmentRevision) {
        public ProviderActor {
            digestBytes(certificateSha256);
            if (enrollmentRevision <= 0) throw invalid();
        }
    }

    /** The exact original reserve frame binds its selected target and stable draft digest. */
    static void requireSelectedReserve(Selector selected, boolean terminal, TransferTarget exactTarget,
            ByteString body) {
        byte[] raw = body.toByteArray();
        byte[] target = exactTarget.canonicalBytes(MAX_OBJECT_BYTES);
        boolean write = !terminal && raw.length > 0 && raw[0] == WRITE_RESERVE;
        byte[] domain = terminal ? TERMINAL_DOMAIN : DRAFT_DOMAIN;
        if (raw.length <= target.length || !write && raw[0] != (terminal ? 7 : 2)
                || !java.security.MessageDigest.isEqual(target,
                        java.util.Arrays.copyOfRange(raw, raw.length - target.length, raw.length))
                || !java.security.MessageDigest.isEqual(digestBytes(selected.draftSha256()),
                        hash(write ? WRITE_DOMAIN : domain,
                                java.util.Arrays.copyOfRange(raw, 1, raw.length)))) {
            throw invalid();
        }
    }

    /** Original stable mutation identity; live server actor proof is accepted separately. */
    public record EncodedJournalIntent(int action, ByteString operationId, ByteString canonicalOriginalBody,
            ByteString intentSha256, Instant originalDeadline, Selector selector) {
        public EncodedJournalIntent {
            operationId = MetaWireCodec.snapshot(operationId);
            canonicalOriginalBody = MetaWireCodec.snapshot(canonicalOriginalBody);
            intentSha256 = MetaWireCodec.snapshot(intentSha256);
        }

        IntentEnvelope envelope() {
            return IntentEnvelopeCodec.journal(QueryJournalAction.forNumber(action), canonicalOriginalBody);
        }

        @Override public ByteString operationId() { return MetaWireCodec.snapshot(operationId); }
        @Override public ByteString canonicalOriginalBody() { return MetaWireCodec.snapshot(canonicalOriginalBody); }
        @Override public ByteString intentSha256() { return MetaWireCodec.snapshot(intentSha256); }
    }

    /** Original initial event reservation, before any provider I/O. */
    public static EncodedJournalIntent reserve(Draft draft, Instant deadline) {
        return action(2, draft.selector(), deadline, out -> writeDraft(out, draft));
    }

    /** Original terminal event reservation, before physical publication. */
    public static EncodedJournalIntent reserveTerminal(TerminalDraft terminal, Instant deadline) {
        return action(7, terminal.selector(), deadline, out -> writeTerminal(out, terminal));
    }

    /** Original one-shot START; only genuine new server admission permits I/O. */
    public static EncodedJournalIntent start(Selector selector, ProviderActor actor, boolean terminal,
            Instant deadline) {
        return action(terminal ? 8 : 3, selector, deadline, out -> {
            writeSelector(out, selector);
            writeActor(out, actor);
        });
    }

    /** Exact original START semantic commitment bound to selected target and actor. */
    public static String startCommitment(Selector selector, ProviderActor actor, TransferTarget target,
            boolean terminal, Instant originalStartDeadline) {
        var op = operationId(terminal ? 8 : 3, selector);
        return HexFormat.of().formatHex(hash(START_DOMAIN, encode(out -> {
            out.write(digestBytes(selector.draftSha256()));
            writeActor(out, actor);
            out.write(target.canonicalBytes(MAX_OBJECT_BYTES));
            frame(out, op);
            SourceIssuerIntentCodec.writeInstant(out, originalStartDeadline);
        })));
    }

    /** Retains the original immutable version from the actual joined provider ACK. */
    public static EncodedJournalIntent acknowledge(Selector selector, ProviderActor actor, String startSha256,
            TransferTarget target, TransferObject original, boolean terminal, Instant deadline) {
        return action(terminal ? 9 : 4, selector, deadline, out -> {
            writeSelector(out, selector);
            writeActor(out, actor);
            writeOriginal(out, startSha256, target, original);
        });
    }

    /** Independently verified original canonical event and exact version. */
    public static EncodedJournalIntent verify(Selector selector, ProviderActor actor, String startSha256,
            TransferTarget target, TransferObject original, String observedDraftSha256, boolean terminal,
            Instant deadline) {
        if (!java.security.MessageDigest.isEqual(digestBytes(observedDraftSha256),
                digestBytes(selector.draftSha256()))) {
            throw invalid();
        }
        return action(terminal ? 10 : 5, selector, deadline, out -> {
            writeSelector(out, selector);
            writeActor(out, actor);
            writeOriginal(out, startSha256, target, original);
            out.write(digestBytes(observedDraftSha256));
        });
    }

    /** Current original Coordinator commits only the selected verified event. */
    public static EncodedJournalIntent commit(Selector selector, SourceCatalogIntentCodec.DdlOwner owner,
            boolean terminal, Instant deadline) {
        if (!owner.anchor().executionId().equals(selector.queryId())) throw invalid();
        return action(terminal ? TERMINAL_COMMIT : 6, selector, deadline, out -> {
            writeSelector(out, selector);
            SourceCatalogIntentCodec.writeOwner(out, owner);
        });
    }

    private static EncodedJournalIntent action(int tag, Selector selector, Instant deadline,
            SourceCatalogIntentCodec.Writer bodyWriter) {
        byte[] body = encode(out -> {
            out.writeByte(tag);
            bodyWriter.write(out);
        });
        byte[] operation = operationId(tag, selector);
        byte[] digest = hash(INTENT_DOMAIN, encode(out -> {
            frame(out, operation);
            SourceIssuerIntentCodec.writeInstant(out, deadline);
            frame(out, body);
        }));
        return new EncodedJournalIntent(tag, ByteString.copyFrom(operation), ByteString.copyFrom(body),
                ByteString.copyFrom(digest), deadline, selector);
    }

    private static byte[] operationId(int tag, Selector selector) {
        return hash(OP_DOMAIN, encode(out -> {
            out.writeByte(tag);
            text(out, selector.queryId(), AnchorIdentity.MAX_ID_UTF8_BYTES);
            SourceIssuerIntentCodec.writeUuid(out, selector.eventId());
        }));
    }

    /** Rebuild the accepted object's event prefix without inventing a lease for its historical owner. */
    public static byte[] acceptedBytes(AcceptedRecord record) {
        var event = record.accepted();
        return encode(out -> {
            writeHistoricalOwner(out, record.owner());
            new AcceptedPayload(record.subject(), record.originalKeySha256(), record.originalScopedRequestSha256(),
                    record.sqlAdmissionSha256(), record.assignmentStatementSha256(), record.explicitKey(),
                    record.retentionMillis(), event.eventId(), event.timestampMillis(), event.acceptanceSha256())
                    .write(out);
        });
    }

    /** Rebuild only a committed terminal event. A queued record has no such object. */
    public static byte[] terminalBytes(AcceptedRecord record) {
        var event = record.terminal().orElseThrow(QueryJournalIntentCodec::invalid);
        return encode(out -> {
            writeHistoricalOwner(out, event.successor().orElse(record.owner()));
            writeTerminalPayload(out, event.state(), event.eventId(), event.timestampMillis());
        });
    }

    static byte[] publicationBytes(AcceptedRecord record, UUID eventId, String commit, Optional<String> source) {
        return encode(out -> {
            writeHistoricalOwner(out, record.owner());
            writePublication(out, eventId, record.accepted().acceptanceSha256(), commit, source);
        });
    }

    private static void writePublication(DataOutputStream out, UUID eventId, String acceptance,
            String commit, Optional<String> source) throws IOException {
        SourceIssuerIntentCodec.writeUuid(out, eventId);
        out.write(digestBytes(acceptance));
        out.write(digestBytes(commit));
        out.writeBoolean(source.isPresent());
        if (source.isPresent()) out.write(digestBytes(source.orElseThrow()));
    }

    private static void writeHistoricalOwner(DataOutputStream out, HistoricalOwner owner) throws IOException {
        SourceCatalogIntentCodec.writeOwner(out, owner.queryId(), owner.coordinatorId(), owner.coordinatorIncarnation(),
                owner.originalFence(), owner.originalCertificateSha256(), owner.originalEnrollmentRevision());
    }

    private record AcceptedPayload(SourceIssuerIntentCodec.Owner subject, String idempotencySha256,
            String requestFingerprint, String admissionSha256, Optional<String> assignmentStatementSha256,
            boolean explicitKey, long retentionMillis, UUID eventId, long timestampMillis, String acceptanceSha256) {
        private void write(DataOutputStream out) throws IOException {
            SourceIssuerIntentCodec.writeOwner(out, subject);
            out.write(digestBytes(idempotencySha256));
            out.write(digestBytes(requestFingerprint));
            out.write(digestBytes(admissionSha256));
            out.writeBoolean(assignmentStatementSha256.isPresent());
            if (assignmentStatementSha256.isPresent()) {
                out.write(digestBytes(assignmentStatementSha256.orElseThrow()));
            }
            out.writeBoolean(explicitKey);
            out.writeLong(retentionMillis);
            SourceIssuerIntentCodec.writeUuid(out, eventId);
            out.writeLong(timestampMillis);
            out.write(digestBytes(acceptanceSha256));
        }
    }

    private static void writeDraft(DataOutputStream out, Draft value) throws IOException {
        new EventFields(value.owner(), value.subject(), value.idempotencySha256(), value.requestFingerprint(),
                value.admissionSha256(), value.assignmentStatementSha256(), value.explicitKey(),
                value.retentionMillis(), value.eventId(), value.timestampMillis(), value.acceptanceSha256()).write(out);
        out.write(value.target().canonicalBytes(MAX_OBJECT_BYTES));
    }

    private static void writeTerminal(DataOutputStream out, TerminalDraft value) throws IOException {
        writeTerminalFields(out, value.owner(), value.state(), value.eventId(), value.timestampMillis());
        out.write(value.target().canonicalBytes(MAX_OBJECT_BYTES));
    }

    /** Owner bytes followed by the state tag, event UUID and timestamp, all fixed width after the owner. */
    public static int terminalEventSize(SourceCatalogIntentCodec.DdlOwner owner) {
        int ownerBytes = encode(out -> SourceCatalogIntentCodec.writeOwner(out, owner)).length;
        return ownerBytes + Byte.BYTES + 3 * Long.BYTES;
    }

    private static void writeTerminalFields(DataOutputStream out, SourceCatalogIntentCodec.DdlOwner owner,
            TerminalState state, UUID eventId, long timestampMillis) throws IOException {
        SourceCatalogIntentCodec.writeOwner(out, owner);
        writeTerminalPayload(out, state.tag(), eventId, timestampMillis);
    }

    private static void writeTerminalPayload(DataOutputStream out, int state, UUID eventId, long timestampMillis)
            throws IOException {
        if (state < TerminalState.FINISHED.tag() || state > TerminalState.CANCELLED.tag()) throw invalid();
        out.writeByte(state);
        SourceIssuerIntentCodec.writeUuid(out, eventId);
        out.writeLong(timestampMillis);
    }

    private static void writeSelector(DataOutputStream out, Selector selector) throws IOException {
        text(out, selector.queryId(), AnchorIdentity.MAX_ID_UTF8_BYTES);
        SourceIssuerIntentCodec.writeUuid(out, selector.eventId());
        out.write(digestBytes(selector.draftSha256()));
    }

    private static void writeActor(DataOutputStream out, ProviderActor actor) throws IOException {
        out.write(digestBytes(actor.certificateSha256()));
        out.writeLong(actor.enrollmentRevision());
    }

    private static void writeOriginal(DataOutputStream out, String startSha256, TransferTarget target,
            TransferObject original) throws IOException {
        target.requireMatches(original, MAX_OBJECT_BYTES);
        out.write(digestBytes(startSha256));
        original.encodeTo(out);
    }

    private static void requireEvent(UUID event) {
        Objects.requireNonNull(event);
        if (event.getLeastSignificantBits() == 0 && event.getMostSignificantBits() == 0) throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid original query journal action");
    }
}
