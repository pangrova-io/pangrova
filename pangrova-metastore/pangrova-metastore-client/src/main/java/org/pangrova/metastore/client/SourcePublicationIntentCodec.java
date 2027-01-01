package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobCandidateSelection;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageMemberResult;
import org.pangrova.protocol.meta.v1.IntentEnvelope;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Original managed Lance source publication and stage intent encoding.
 * No generated transport actor, caller authority grant or physical provider I/O is encoded here.
 */
@Internal
public final class SourcePublicationIntentCodec {
    private static final byte[] SOURCE_SCOPE = ascii("system/security-source-publication/v1");
    private static final byte[] EXECUTION_SCOPE = ascii("system/execution-owner/v1");
    private static final byte[] INTENT_DOMAIN = ascii("PANGROVA-META-ORIGINAL-SOURCE-PUBLICATION-V17\0");
    private static final byte[] PREPARE_OP = ascii("PANGROVA-META-ORIGINAL-SOURCE-PREPARATION-OP-V17\0");
    private static final byte[] STAGE_START = ascii("PANGROVA-META-ORIGINAL-STAGE-START-V17\0");
    private static final int MAX_PREFIX = 258;
    private static final long MAX_STAGE = 256L * 1024 * 1024;
    private static final long MAX_METADATA = 8L * 1024 * 1024;
    private static final long MAX_FRAME = 16L * 1024 * 1024;
    private static final int MAX_TEXT = 4096;
    private static final int MAX_FRAME_ROWS = 4096;
    private static final int MAX_INVENTORY_RESPONSE = 300 * 1024;
    private static final int MAX_MEMBER_RESPONSE = 4096;
    private static final int MAX_SELECTION_RESPONSE = 400 * 1024;
    static final int FRAME_START = 11;
    static final int FRAME_ACK = 12;
    static final int FRAME_VERIFY = 13;

    private SourcePublicationIntentCodec() {}

    /** Original native table identity and exact qualified deployment storage scope. */
    public record SourceIdentity(String tenant, String catalog, String schema, String table,
            String tableId, String datasetUri, String deploymentIncarnation, long generation,
            long deploymentRevision, String exactStorageScopeSha256) {
        public SourceIdentity {
            for (String part : Arrays.asList(tenant, catalog, schema, table)) {
                if ("*".equals(part)) throw invalid();
            }
            if (datasetUri == null || !(datasetUri.startsWith("s3://") || datasetUri.startsWith("oss://"))
                    || generation <= 0 || deploymentRevision <= 0) throw invalid();
            digestBytes(exactStorageScopeSha256);
        }
    }

    /** Exact previously selected original query anchor and elected write journal. */
    public record Write(SourceIdentity source, DdlOwner owner, String principal,
            String fingerprint, String electedJournalSha256, long baseHeadRevision, long baseVersion) {
        public Write {
            Objects.requireNonNull(source);
            Objects.requireNonNull(owner);
            if (owner.anchor().fencingToken() <= 0 || baseHeadRevision <= 0 || baseVersion < 0) throw invalid();
            digestBytes(fingerprint);
            digestBytes(electedJournalSha256);
        }
    }

    /** Recompute the exact PENDING, unheld eager INSERT journal. The server re-elects from durable Worker terminals. */
    public static Write electedGenesis(SourceTaskIntentCodec.Owner original, String fingerprint, String authorization,
            String fragments, String cohort, long rows) {
        if (original.baseHeadRevision() != Math.addExact(original.baseVersion(),1) || rows <= 0 || rows > MAX_FRAME_ROWS
                || !original.authorizationSha256().equals(authorization)) throw invalid();
        var owner = original.coordinator();
        var anchor = owner.anchor();
        var bytes = encode(out -> {
            writeSourceIdentity(out, original.source());
            for (var identity : Arrays.asList(anchor.executionId(), original.principal(), anchor.ownerId(), anchor.ownerIncarnation())) {
                text(out, identity, MAX_TEXT);
            }
            out.writeLong(anchor.fencingToken());
            for (var sha : Arrays.asList(fingerprint, authorization, fragments, cohort)) out.write(digestBytes(sha));
            out.writeLong(rows);
            out.writeByte(0); // no retained-source hold in this eager INSERT
            out.writeByte(0); // no release without a hold
            out.writeByte(1); // Pending
            out.writeByte(0); // no finalization before actual Native stage acceptance
        });
        var journal = java.util.HexFormat.of().formatHex(hash(ascii("original-elected-write-journal-v17\0"), bytes));
        return new Write(original.source(), owner, original.principal(), fingerprint, journal, original.baseHeadRevision(),original.baseVersion());
    }

    public sealed interface Preparation permits Allocate, Seal, SealGenesisObservation {
        int tag();
    }

    public record Allocate() implements Preparation {
        @Override public int tag() { return 1; }
    }

    public record SealGenesisObservation(LanceBlobCandidateObserveResult original) implements Preparation {
        public SealGenesisObservation {
            original = MetaWireCodec.snapshot(original, LanceBlobCandidateObserveResult.parser());
            if (!original.getSdkJoined() || original.getSerializedSize() > 1024) throw invalid();
        }
        @Override public int tag() { return 3; }
    }

    public record Seal(String selectedStageSha256) implements Preparation {
        public Seal { digestBytes(selectedStageSha256); }
        @Override public int tag() { return 2; }
    }

    public record Acceptance(String authorizationReceiptSha256, String electedFragmentsSha256,
            String sealReceiptSha256, String candidateSha256) {
        public Acceptance {
            digestBytes(authorizationReceiptSha256);
            digestBytes(electedFragmentsSha256);
            digestBytes(sealReceiptSha256);
            digestBytes(candidateSha256);
        }
    }

    /** Original Worker process, fencing and exact immutable root enrollment/registration. */
    public record StageWorker(String workerId, UUID admissionDomainId, UUID incarnationId,
            long generation, long token, String certificateSha256, long enrollmentRevision,
            long registrationRevision) {
        public StageWorker {
            Objects.requireNonNull(admissionDomainId);
            Objects.requireNonNull(incarnationId);
            if (workerId == null || workerId.codePointCount(0, workerId.length()) > 128
                    || generation <= 0 || token <= 0 || enrollmentRevision <= 0
                    || registrationRevision <= 0) throw invalid();
            digestBytes(certificateSha256);
        }
    }

    public record StageIssue(String allocationSha256, String signedReleaseSha256,
            String requestSha256, StageWorker producer, String invocationId, UUID transaction,
            long timestampNanos, long stageBytes, long metadataBytes) {
        public StageIssue {
            digestBytes(allocationSha256);
            digestBytes(signedReleaseSha256);
            digestBytes(requestSha256);
            Objects.requireNonNull(producer);
            requireStage(transaction, timestampNanos, stageBytes, metadataBytes);
        }
    }

    public record ObserverIssue(StageWorker observer, String invocationId,
            String requestSha256, String selectionSha256, ObjectRef selectionFrame) {
        public ObserverIssue(StageWorker observer,String invocationId,String requestSha256,String selectionSha256) {
            this(observer,invocationId,requestSha256,selectionSha256,null);
        }
        public ObserverIssue {
            if (selectionFrame!=null && (!selectionFrame.contentSha256().equals(selectionSha256)
                    || selectionFrame.revision().sizeBytes()<=0 || selectionFrame.revision().sizeBytes()>MAX_SELECTION_RESPONSE))
                throw invalid();
            Objects.requireNonNull(observer);
            digestBytes(requestSha256);
            digestBytes(selectionSha256);
        }
    }

    public record StageInputFrame(String fingerprint, String allocationSha256, String cohortSha256,
            ObjectRef frame, StageWorker producer, UUID transaction, long timestampNanos,
            long stageBytes, long metadataBytes, long rows) {
        public StageInputFrame {
            digestBytes(fingerprint);
            digestBytes(allocationSha256);
            digestBytes(cohortSha256);
            Objects.requireNonNull(frame).requireLimit(MAX_FRAME);
            Objects.requireNonNull(producer);
            requireStage(transaction, timestampNanos, stageBytes, metadataBytes);
            if (rows <= 0 || rows > MAX_FRAME_ROWS) throw invalid();
        }
    }

    public sealed interface StageAction permits Issue, Initial, Start, Ack, Verify, Finalize,
            Retire, IssueObserver, ObserveCandidate, FrameReserve, FrameStart, FrameAck, FrameVerify {
        int tag();
        default OptionalInt ordinal() { return OptionalInt.empty(); }
        default boolean mayEnterIo() { return false; }
    }

    public record Issue(StageIssue proof) implements StageAction {
        @Override public int tag() { return 1; }
        @Override public boolean mayEnterIo() { return true; }
    }

    public record Initial(LanceBlobStageInventory original) implements StageAction {
        public Initial {
            original = MetaWireCodec.snapshot(original, LanceBlobStageInventory.parser());
        }

        @Override public LanceBlobStageInventory original() { return original.toBuilder().build(); }

        @Override public int tag() { return 2; }
    }

    public record Start(int memberOrdinal, StageWorker verifier) implements StageAction {
        public Start(int ordinal) { this(ordinal, null); }
        @Override public int tag() { return 3; }
        @Override public OptionalInt ordinal() { return OptionalInt.of(memberOrdinal); }
        @Override public boolean mayEnterIo() { return true; }
    }

    public record Ack(int memberOrdinal, String originalStartSha256,
            LanceBlobStageMemberResult original) implements StageAction {
        public Ack {
            original = MetaWireCodec.snapshot(original, LanceBlobStageMemberResult.parser());
        }

        @Override public LanceBlobStageMemberResult original() { return original.toBuilder().build(); }

        @Override public int tag() { return 4; }
        @Override public OptionalInt ordinal() { return OptionalInt.of(memberOrdinal); }
    }

    public record Verify(int memberOrdinal, String originalStartSha256,
            LanceBlobStageMemberResult original) implements StageAction {
        public Verify {
            original = MetaWireCodec.snapshot(original, LanceBlobStageMemberResult.parser());
        }

        @Override public LanceBlobStageMemberResult original() { return original.toBuilder().build(); }

        @Override public int tag() { return 5; }
        @Override public OptionalInt ordinal() { return OptionalInt.of(memberOrdinal); }
    }

    public record Finalize(LanceBlobStageInventory original) implements StageAction {
        public Finalize {
            original = MetaWireCodec.snapshot(original, LanceBlobStageInventory.parser());
        }

        @Override public LanceBlobStageInventory original() { return original.toBuilder().build(); }

        @Override public int tag() { return 6; }
    }

    public record Retire(LanceBlobStageControlResult original) implements StageAction {
        public Retire {
            original = MetaWireCodec.snapshot(original, LanceBlobStageControlResult.parser());
        }

        @Override public LanceBlobStageControlResult original() { return original.toBuilder().build(); }

        @Override public int tag() { return 7; }
    }

    public record IssueObserver(ObserverIssue proof, LanceBlobCandidateSelection original) implements StageAction {
        public IssueObserver {
            original = MetaWireCodec.snapshot(original, LanceBlobCandidateSelection.parser());
        }

        @Override public LanceBlobCandidateSelection original() { return original.toBuilder().build(); }

        @Override public int tag() { return 8; }
        @Override public boolean mayEnterIo() { return true; }
    }

    public record ObserveCandidate(LanceBlobCandidateObserveResult original) implements StageAction {
        public ObserveCandidate {
            original = MetaWireCodec.snapshot(original, LanceBlobCandidateObserveResult.parser());
        }

        @Override public LanceBlobCandidateObserveResult original() { return original.toBuilder().build(); }

        @Override public int tag() { return 9; }
    }

    public record FrameReserve(StageIssue proof, ObjectTarget target) implements StageAction {
        @Override public int tag() { return 10; }
    }

    public record FrameStart() implements StageAction {
        @Override public int tag() { return FRAME_START; }
        @Override public boolean mayEnterIo() { return true; }
    }

    public record FrameAck(String startSha256, ObjectRef revision) implements StageAction {
        @Override public int tag() { return FRAME_ACK; }
    }

    public record FrameVerify(String startSha256, StageInputFrame frame) implements StageAction {
        @Override public int tag() { return FRAME_VERIFY; }
    }

    public record EncodedIntent(int discriminator, ByteString operationId, ByteString canonicalOriginalBody,
            ByteString intentSha256, Instant originalDeadline) {
        public EncodedIntent {
            operationId = MetaWireCodec.snapshot(operationId);
            canonicalOriginalBody = MetaWireCodec.snapshot(canonicalOriginalBody);
            intentSha256 = MetaWireCodec.snapshot(intentSha256);
        }

        IntentEnvelope envelope() {
            return IntentEnvelopeCodec.source(discriminator, canonicalOriginalBody);
        }

        @Override public ByteString operationId() { return MetaWireCodec.snapshot(operationId); }
        @Override public ByteString canonicalOriginalBody() { return MetaWireCodec.snapshot(canonicalOriginalBody); }
        @Override public ByteString intentSha256() { return MetaWireCodec.snapshot(intentSha256); }
    }

    /** Command28 derives its operation ID from the same original elected write, never a new random request. */
    public static EncodedIntent prepare(Write write, Preparation action, Instant deadline) {
        Objects.requireNonNull(action);
        byte[] body = encode(out -> writePreparation(out, write, action));
        byte[] operation = hash(PREPARE_OP, encode(out -> {
            text(out, write.owner().anchor().executionId(), MAX_TEXT);
            out.write(digestBytes(write.fingerprint()));
            out.writeByte(action.tag());
        }));
        return command(
                SourceIntentKind.SOURCE_INTENT_KIND_PREPARE_VALUE, ByteString.copyFrom(operation), body, deadline);
    }

    /** The original accepted publication CAS, with the original caller-owned stable operation identity. */
    public static EncodedIntent accept(Write write, Acceptance acceptance, ByteString operation, Instant deadline) {
        return accept(write, acceptance, null, operation, deadline);
    }

    /** An eager new Blob origin must join the real foreground WriteQuality original in the same source CAS. */
    public static EncodedIntent accept(Write write, Acceptance acceptance, WriteQualityRules.Permit genesis,
            ByteString operation, Instant deadline) {
        byte[] body = encode(out -> {
            writeSubject(out, write);
            out.writeLong(write.owner().anchor().fencingToken());
            out.write(digestBytes(write.owner().coordinatorCertificate()));
            out.writeLong(write.owner().enrollmentRevision());
            out.write(digestBytes(write.fingerprint()));
            out.write(digestBytes(acceptance.authorizationReceiptSha256()));
            out.write(digestBytes(acceptance.electedFragmentsSha256()));
            out.write(digestBytes(acceptance.sealReceiptSha256()));
            out.write(digestBytes(acceptance.candidateSha256()));
            if (genesis == null) {
                out.writeLong(write.baseHeadRevision());
                out.writeLong(write.baseVersion());
            } else {
                var q = genesis.original();
                var scope = q.scope();
                var s = write.source();
                if (write.baseHeadRevision()!=Math.addExact(write.baseVersion(),1) || q.expectedHeadRevision()!=write.baseHeadRevision()
                        || !write.owner().equals(q.owner()) || !write.fingerprint().equals(q.commitFingerprint())
                        || !s.tenant().equals(scope.tenant()) || !write.principal().equals(scope.principal())
                        || !s.catalog().equals(scope.catalog()) || !s.schema().equals(scope.schema()) || !s.table().equals(scope.table())
                        || !s.deploymentIncarnation().equals(scope.catalogIncarnation()) || s.deploymentRevision() != q.catalogRevision()) {
                    throw invalid();
                }
                out.writeLong(0); // impossible old head identifies the new bounded explicit genesis encoding
                out.writeLong(write.baseVersion());
                out.writeByte(write.baseVersion()==0 ? 1 : 2);
                out.writeLong(scope.tableUuid().getMostSignificantBits());
                out.writeLong(scope.tableUuid().getLeastSignificantBits());
                out.write(digestBytes(q.acceptanceSha256()));
                out.writeLong(scope.authorizationRevision());
                out.writeLong(genesis.ruleRevision());
                out.writeBoolean(genesis.proof().isPresent());
                if (genesis.proof().isPresent()) {
                    var result = genesis.proof().orElseThrow();
                    out.write(digestBytes(result.eventSha256()));
                    out.writeLong(result.appliedRevision());
                    out.write(digestBytes(result.contentSha256()));
                    out.write(digestBytes(result.sourceSha256()));
                }
            }
        });
        return command(SourceIntentKind.SOURCE_INTENT_KIND_ACCEPT_VALUE, operation, body, deadline);
    }

    /** Command29 canonical encoding of the original stage response/action. The actual mTLS-selected actor still
     * has to match the certificate named by the authoritative stage; its string is not a credential.
     */
    public static EncodedIntent stage(Write write, String acceptedActorCertificate, StageAction action,
            ByteString operation, Instant deadline) {
        Objects.requireNonNull(action);
        byte[] body = encode(out -> {
            writePreparation(out, write, new Allocate());
            out.write(digestBytes(acceptedActorCertificate));
            out.writeByte(action.tag());
            writeStage(out, write, action, operation);
        });
        return command(SourceIntentKind.SOURCE_INTENT_KIND_STAGE_VALUE, operation, body, deadline);
    }

    static byte[] stageStart(Write write, int ordinal, ByteString operation) {
        requireOrdinal(ordinal);
        requireOperation(operation);
        return hash(STAGE_START, encode(out -> {
            out.write(digestBytes(write.fingerprint()));
            out.writeShort(ordinal);
            out.write(operation.toByteArray());
        }));
    }

    static EncodedIntent command(int discriminator, ByteString operation, byte[] body, Instant deadline) {
        requireOperation(operation);
        Objects.requireNonNull(deadline);
        byte[] intent = hash(INTENT_DOMAIN, encode(out -> {
            frame(out, SOURCE_SCOPE);
            frame(out, operation.toByteArray());
            out.writeLong(deadline.getEpochSecond());
            out.writeInt(deadline.getNano());
            out.writeByte(discriminator);
            out.write(body);
        }));
        return new EncodedIntent(discriminator, operation, ByteString.copyFrom(body),
                ByteString.copyFrom(intent), deadline);
    }

    private static void writeSubject(DataOutputStream out, Write write) throws IOException {
        writeSourceSubject(out, write.source(), write.owner(), write.principal());
    }

    static void writeSourceIdentity(DataOutputStream out, SourceIdentity source) throws IOException {
        for (String value : Arrays.asList(source.tenant(), source.catalog(), source.schema(), source.table())) {
            text(out, value, 1024);
        }
        for (String value : Arrays.asList(source.tableId(), source.datasetUri(), source.deploymentIncarnation())) {
            text(out, value, MAX_TEXT);
        }
        out.writeLong(source.generation());
        out.writeLong(source.deploymentRevision());
        out.write(digestBytes(source.exactStorageScopeSha256()));
    }

    static void writeSourceSubject(DataOutputStream out, SourceIdentity source, DdlOwner owner, String principal)
            throws IOException {
        writeSourceIdentity(out, source);
        frame(out, EXECUTION_SCOPE);
        var anchor = owner.anchor();
        for (String value : Arrays.asList(anchor.executionId(), principal, anchor.ownerId(),
                anchor.ownerIncarnation())) {
            text(out, value, MAX_TEXT);
        }
    }

    private static void writePreparation(DataOutputStream out, Write write, Preparation action) throws IOException {
        if (write.baseVersion() < 0 || write.baseVersion() == 0 && write.baseHeadRevision() != 1) throw invalid();
        writeSubject(out, write);
        out.writeLong(write.owner().anchor().fencingToken());
        out.writeLong(write.owner().enrollmentRevision());
        out.write(digestBytes(write.owner().coordinatorCertificate()));
        out.write(digestBytes(write.fingerprint()));
        out.write(digestBytes(write.electedJournalSha256()));
        out.writeLong(write.baseHeadRevision());
        out.writeLong(write.baseVersion());
        out.writeByte(action.tag());
        if (action instanceof SealGenesisObservation s) { if (write.baseHeadRevision()!=Math.addExact(write.baseVersion(),1)) throw invalid(); out.writeShort(s.original().getSerializedSize()); out.write(s.original().toByteArray()); }
        if (action instanceof Seal seal) out.write(digestBytes(seal.selectedStageSha256()));
    }

    static void writeWorker(DataOutputStream out, StageWorker worker) throws IOException {
        for (String value : Arrays.asList(worker.workerId(), worker.admissionDomainId().toString(),
                worker.incarnationId().toString())) {
            text(out, value, MAX_TEXT);
        }
        out.writeLong(worker.generation());
        out.writeLong(worker.token());
        out.write(digestBytes(worker.certificateSha256()));
        out.writeLong(worker.enrollmentRevision());
        out.writeLong(worker.registrationRevision());
    }

    private static void writeIssue(DataOutputStream out, StageIssue issue) throws IOException {
        out.write(digestBytes(issue.allocationSha256()));
        out.write(digestBytes(issue.signedReleaseSha256()));
        out.write(digestBytes(issue.requestSha256()));
        writeWorker(out, issue.producer());
        text(out, issue.invocationId(), MAX_TEXT);
        writeStageTime(out, issue.transaction(), issue.timestampNanos(), issue.stageBytes(), issue.metadataBytes());
    }

    private static void writeStageTime(DataOutputStream out, UUID uuid, long timestamp,
            long stageBytes, long metadataBytes) throws IOException {
        out.writeLong(uuid.getMostSignificantBits());
        out.writeLong(uuid.getLeastSignificantBits());
        out.writeLong(timestamp);
        out.writeLong(stageBytes);
        out.writeLong(metadataBytes);
    }

    private static void writeFrame(DataOutputStream out, StageInputFrame frame) throws IOException {
        out.write(digestBytes(frame.fingerprint()));
        out.write(digestBytes(frame.allocationSha256()));
        out.write(digestBytes(frame.cohortSha256()));
        ImmutableRootRefCodec.writeObject(out, frame.frame());
        writeWorker(out, frame.producer());
        writeStageTime(out, frame.transaction(), frame.timestampNanos(), frame.stageBytes(), frame.metadataBytes());
        out.writeLong(frame.rows());
    }

    private static void writeStage(DataOutputStream out, Write write, StageAction action, ByteString operation)
            throws IOException {
        if (action instanceof Issue a) {
            writeIssue(out, a.proof());
        } else if (action instanceof Initial a) {
            body(out, a.original(), MAX_INVENTORY_RESPONSE);
        } else if (action instanceof Start a) {
            requireOrdinal(a.memberOrdinal());
            if (write.baseVersion()==0 && a.verifier()==null) throw invalid();
            if (a.verifier() != null) { out.writeShort(0xffff); writeWorker(out, a.verifier()); }
            out.writeShort(a.memberOrdinal());
            out.write(stageStart(write, a.memberOrdinal(), operation));
        } else if (action instanceof Ack a) {
            writeMember(out, a.memberOrdinal(), a.originalStartSha256(), a.original());
        } else if (action instanceof Verify a) {
            writeMember(out, a.memberOrdinal(), a.originalStartSha256(), a.original());
        } else if (action instanceof Finalize a) {
            body(out, a.original(), MAX_INVENTORY_RESPONSE);
        } else if (action instanceof Retire a) {
            body(out, a.original(), 1024);
        } else if (action instanceof IssueObserver a) {
            writeWorker(out, a.proof().observer());
            text(out, a.proof().invocationId(), MAX_TEXT);
            out.write(digestBytes(a.proof().requestSha256()));
            if (a.proof().selectionFrame()!=null) {
                if (a.original().getSerializedSize()!=a.proof().selectionFrame().revision().sizeBytes()) throw invalid();
                out.write(new byte[32]);
            }
            out.write(digestBytes(a.proof().selectionSha256()));
            if (a.proof().selectionFrame()!=null) ImmutableRootRefCodec.writeObject(out,a.proof().selectionFrame());
            body(out, a.original(), MAX_SELECTION_RESPONSE);
        } else if (action instanceof ObserveCandidate a) {
            body(out, a.original(), 1024);
        } else if (action instanceof FrameReserve a) {
            writeIssue(out, a.proof());
            out.write(ImmutableRootRefCodec.encodeTarget(a.target(), MAX_FRAME));
        } else if (action instanceof FrameAck a) {
            out.write(digestBytes(a.startSha256()));
            a.revision().requireLimit(MAX_FRAME);
            ImmutableRootRefCodec.writeObject(out, a.revision());
        } else if (action instanceof FrameVerify a) {
            out.write(digestBytes(a.startSha256()));
            writeFrame(out, a.frame());
        } else if (!(action instanceof FrameStart)) {
            throw invalid();
        }
    }

    private static void writeMember(DataOutputStream out, int ordinal, String start, Message original)
            throws IOException {
        requireOrdinal(ordinal);
        out.writeShort(ordinal);
        out.write(digestBytes(start));
        body(out, original, MAX_MEMBER_RESPONSE);
    }

    private static void body(DataOutputStream out, Message original, int max) throws IOException {
        MetaWireCodec.requireKnown(Objects.requireNonNull(original));
        byte[] bytes = original.toByteArray();
        if (bytes.length == 0 || bytes.length > max) throw invalid();
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static void requireOperation(ByteString value) {
        if (value == null || value.isEmpty() || value.size() > 128) throw invalid();
    }

    private static void requireOrdinal(int ordinal) {
        if (ordinal < 0 || ordinal > MAX_PREFIX) throw invalid();
    }

    private static void requireStage(UUID transaction, long timestamp, long stageBytes, long metadataBytes) {
        if (transaction == null || transaction.equals(new UUID(0, 0)) || timestamp <= 0
                || stageBytes <= 0 || stageBytes > MAX_STAGE || metadataBytes < 64 * 1024
                || metadataBytes > MAX_METADATA) throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid canonical original source publication intent");
    }
}
