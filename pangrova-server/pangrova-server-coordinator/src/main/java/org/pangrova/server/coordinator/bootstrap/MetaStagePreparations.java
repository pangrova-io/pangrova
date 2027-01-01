package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.coordinator.file.importing.StageImportPreparationDispatcher.PreparationJournal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess.Attempt;
import org.pangrova.file.api.importing.StageImportAccess.OriginalIssuance;
import org.pangrova.file.api.importing.StageImportAccess.PredecessorIssuance;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportManifest.CopyReceipt;
import org.pangrova.file.api.importing.StageImportManifest.VerifiedCopy;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.security.api.identity.UserIdentity;

import org.pangrova.metastore.client.StageImportAuthorityClient.TicketStep;
import org.pangrova.file.api.importing.StageImportAccess.Request;
import org.pangrova.file.api.importing.StageImportAccess.Ticket;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageImportPublication;
import org.pangrova.server.coordinator.http.endpoint.file.StageImportSourceResource;
import org.pangrova.common.crypto.Sha256Digests;

import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HexFormat;
import java.util.Objects;

import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.id;
import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.text;

/** Original private admissions under the Stage parent, independent of SQL local-output windows. */
final class MetaStagePreparations implements PreparationJournal, StageImportSourceResource.Tickets {
    private static final int VERSION = 1;
    private static final int MAX_SEAL = 6144;
    private static final int MAX_PORT = 65535;
    private static final int NONCE_BYTES = 32;
    private final SecureRandom random = new SecureRandom();
    private final MetaStageImportIntents requests;
    private final StageImportPublication physical;

    MetaStagePreparations(MetaStageImportIntents requests, StageImportPublication physical) {
        this.physical = Objects.requireNonNull(physical);
        this.requests = Objects.requireNonNull(requests);
    }

    @Override
    public StageImportStore.State confirmed(StageImportStore.State state, UserIdentity actor, ExecutionAnchor anchor) {
        if (physical instanceof MetaStagePublication) return state;
        var row = current(state.manifest(), actor, anchor);
        return MetaStageResults.confirmed(state, row.stored());
    }

    @Override
    public List<StageImportManifest.JoinedExactCopy> confirmedExact(StageImportManifest manifest,
            List<StageImportManifest.JoinedExactCopy> copies, UserIdentity actor, ExecutionAnchor anchor) {
        var row = current(manifest, actor, anchor);
        return MetaStageResults.confirmedExact(manifest, copies, row.stored().joinedSources());
    }

    @Override
    public Ticket reserve(StageImportManifest manifest, StageImportManifest.Source source, Attempt attempt,
            TaskStateEvent event, int copyTlsPort, UserIdentity actor, ExecutionAnchor anchor) {
        var row = current(manifest, actor, anchor);
        if (!anchor.ownerId().equals(attempt.ownerId()) || !anchor.ownerIncarnation().equals(attempt.ownerIncarnation())
                || anchor.fencingToken() != attempt.fencingToken()) {
            throw invalid();
        }
        var state = MetaStageResults.read(physical, row, actor, anchor);
        if (!manifest.equals(state.manifest()) || state.aborted() || state.published().isPresent()
                || row.stored().openTask() != null
                || state.joinedSources().contains(source.sha256())
                || attempt.cleanupOnly() && physical.pendingMultipart(manifest.importId(), manifest.sha256(),
                        actor, anchor).stream().noneMatch(part -> source.sha256().equals(part.sourceSha256()))) {
            throw invalid();
        }
        var original = encode(manifest, source, attempt, event, copyTlsPort);
        var nonce = new byte[NONCE_BYTES];
        random.nextBytes(nonce);
        try {
            requests.ticket(row, anchor, TicketStep.ISSUE, original, digest(nonce));
            return new Ticket(Base64.getUrlEncoder().withoutPadding().encodeToString(nonce));
        } finally {
            Arrays.fill(nonce, (byte) 0);
        }
    }

    static ByteString digest(Ticket ticket) {
        var bytes = Base64.getUrlDecoder().decode(ticket.bearer());
        try {
            if (bytes.length != NONCE_BYTES
                    || !Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).equals(ticket.bearer())) {
                throw invalid();
            }
            return digest(bytes);
        } finally {
            Arrays.fill(bytes, (byte) 0);
        }
    }

    private static ByteString digest(byte[] nonce) {
        return ByteString.copyFrom(Sha256Digests.sha256().digest(nonce));
    }

    @Override
    public List<Attempt> open(StageImportManifest manifest, UserIdentity actor, ExecutionAnchor anchor) {
        var row = current(manifest, actor, anchor);
        String task = row.stored().openTask();
        if (task == null) return List.of();
        var original = parse(manifest, requests.preparation(row, anchor, task, null));
        if (!original.issued().attempt().taskId().equals(task)) throw invalid();
        return List.of(original.issued().attempt());
    }

    record Admission(MetaStageImportIntents.Request row, ByteString original) {}

    Admission require(Request request, UserIdentity actor, ExecutionAnchor anchor, boolean live) {
        var row = requests.owned(request.importId(), anchor);
        var manifest = row.job().manifest().orElseThrow(MetaStagePreparations::invalid);
        MetaStageImportIntents.requireActor(actor, manifest.tenantId(), manifest.principal());
        var task = request.attempt().taskId();
        return require(request, anchor, live, row, manifest, task);
    }

    private Admission require(Request request, ExecutionAnchor anchor, boolean live,
            MetaStageImportIntents.Request row, StageImportManifest manifest, String task) {
        if (!task.equals(row.stored().openTask()) || !manifest.sha256().equals(request.manifestSha256())) {
            throw invalid();
        }
        var original = requests.preparation(row, anchor, task, live ? digest(request.ticket()) : null);
        var parsed = parse(manifest, original);
        if (!parsed.issued().attempt().equals(request.attempt())
                || !manifest.sources().get(parsed.index()).sha256().equals(request.sourceSha256())) {
            throw invalid();
        }
        return new Admission(row, original);
    }

    @Override
    public void redeem(Request request, UserIdentity actor, ExecutionAnchor anchor) {
        var grant = require(request, actor, anchor, false);
        requests.ticket(grant.row(), anchor, TicketStep.REDEEM, grant.original(), digest(request.ticket()));
    }

    @Override
    public StageImportStore.State current(Request request, UserIdentity actor, ExecutionAnchor anchor) {
        var grant = require(request, actor, anchor, true);
        var state = MetaStageResults.read(physical, grant.row(), actor, anchor);
        if (state.aborted() || state.published().isPresent()
                || !grant.row().job().manifest().orElseThrow().equals(state.manifest())) throw invalid();
        return state;
    }

    @Override
    public CopyReceipt prepare(Request request, CopyReceipt receipt, UserIdentity actor, ExecutionAnchor anchor) {
        record(request, receipt, null, actor, anchor);
        return receipt;
    }

    @Override
    public VerifiedCopy verify(Request request, VerifiedCopy proof, UserIdentity actor, ExecutionAnchor anchor) {
        record(request, proof.receipt(), proof.governedFileUri(), actor, anchor);
        return proof;
    }

    private void record(Request request, CopyReceipt receipt, String uri, UserIdentity actor, ExecutionAnchor anchor) {
        var grant = require(request, actor, anchor, true);
        var manifest = grant.row().job().manifest().orElseThrow();
        var source = manifest.requireSource(request.sourceSha256());
        if (request.attempt().cleanupOnly() || manifest.publicationMode() != StagePublicationMode.GOVERNED_CONTENT
                || !source.sha256().equals(receipt.sourceSha256())
                || !StageImportManifest.mimeType(source.relativePath()).equals(receipt.mimeType())) {
            throw invalid();
        }
        manifest.requireReceipt(receipt);
        var state = MetaStageResults.read(physical, grant.row(), actor, anchor);
        if (state.aborted() || state.published().isPresent() || !manifest.equals(state.manifest())) throw invalid();
        var evidence = proof(digest(request.ticket()), receipt, uri);
        requests.ticket(grant.row(), anchor, TicketStep.RECORD, grant.original(), evidence);
    }

    static ByteString proof(ByteString nonce, CopyReceipt receipt, String uri) {
        var content = ByteString.copyFrom(HexFormat.of().parseHex(receipt.object().checksum()));
        var body = nonce.concat(content);
        if (uri == null) return body.concat(ByteString.copyFrom(new byte[]{0}));
        var validated = new VerifiedCopy(receipt, uri);
        String prefix = "pangrova-blob://v2/" + receipt.object().tenantScope() + "/";
        String capability = validated.governedFileUri().substring(prefix.length(), uri.lastIndexOf('/'));
        return body.concat(ByteString.copyFrom(new byte[]{1}))
                .concat(ByteString.copyFrom(HexFormat.of().parseHex(capability)));
    }

    @Override
    public void joined(Request request, byte[] result, boolean success, UserIdentity actor, ExecutionAnchor anchor) {
        var row = requests.owned(request.importId(), anchor);
        var manifest = row.job().manifest().orElseThrow(MetaStagePreparations::invalid);
        MetaStageImportIntents.requireActor(actor, manifest.tenantId(), manifest.principal());
        var task = request.attempt().taskId();
        var receipt = ByteString.copyFrom(result);
        if (!task.equals(row.stored().openTask())) {
            var persisted = requests.joined(row, anchor, task);
            var original = parse(manifest, persisted.original());
            if (!manifest.sha256().equals(request.manifestSha256())
                    || !original.issued().attempt().equals(request.attempt())
                    || !manifest.sources().get(original.index()).sha256().equals(request.sourceSha256())
                    || !receipt.equals(persisted.result())) throw invalid();
            MetaStageResults.requireResult(original.issued(), receipt, success);
            return;
        }
        var grant = require(request, anchor, success, row, manifest, task);
        var issued = decode(manifest, request.attempt(), grant.original());
        MetaStageResults.verify(physical, request, actor, anchor, manifest, issued, receipt, success, grant.row());
        // The task receipt, its joined source and the job revision have a single commit point.
        requests.ticket(grant.row(), anchor, TicketStep.JOIN, grant.original(), receipt);
    }

    @Override
    public void drained(StageImportManifest manifest, Attempt attempt, byte[] receipt,
            UserIdentity actor, ExecutionAnchor anchor) {
        var row = current(manifest, actor, anchor);
        var original = requests.preparation(row, anchor, attempt.taskId(), null);
        var issued = decode(manifest, attempt, original);
        var drain = ByteString.copyFrom(receipt);
        MetaStageResults.requireDrain(issued, drain);
        requests.ticket(row, anchor, TicketStep.DRAIN, original, drain);
    }

    @Override
    public PredecessorIssuance predecessor(StageImportManifest manifest, Attempt attempt,
            UserIdentity actor, ExecutionAnchor anchor) {
        var row = current(manifest, actor, anchor);
        return decode(manifest, attempt, requests.preparation(row, anchor, attempt.taskId(), null));
    }

    private MetaStageImportIntents.Request current(StageImportManifest manifest, UserIdentity actor,
            ExecutionAnchor anchor) {
        MetaStageImportIntents.requireActor(actor, manifest.tenantId(), manifest.principal());
        var row = requests.owned(manifest.importId(), anchor);
        if (row.job().manifest().filter(manifest::equals).isEmpty()) throw invalid();
        return row;
    }

    static ByteString encode(StageImportManifest manifest, StageImportManifest.Source source, Attempt attempt,
            TaskStateEvent event, int copyTlsPort) {
        var issued = event.issuance();
        int index = manifest.sources().indexOf(source);
        if (index < 0 || issued == null || !event.taskId().equals(attempt.taskId())
                || !attempt.workerId().equals(event.workerId()) || !attempt.executionId().equals(event.queryId())
                || copyTlsPort <= 0 || copyTlsPort > MAX_PORT || issued.admissionSeal().length > MAX_SEAL) {
            throw invalid();
        }
        var bytes = ByteString.newOutput();
        try (var out = new DataOutputStream(bytes)) {
            out.writeByte(VERSION);
            id(out, manifest.importId());
            out.writeShort(index);
            out.writeBoolean(attempt.cleanupOnly());
            id(out, event.context().eventId());
            out.writeLong(event.context().timestampMs());
            text(out, attempt.workerId(), issued.workerHost());
            out.writeShort(issued.workerHttpPort());
            out.writeShort(copyTlsPort);
            var seal = issued.admissionSeal();
            out.writeShort(seal.length);
            out.write(seal);
        } catch (IOException e) {
            throw new IllegalStateException("Could not encode Stage admission", e);
        }
        var original = bytes.toByteString();
        decode(manifest, attempt, original);
        return original;
    }

    static PredecessorIssuance decode(StageImportManifest manifest, Attempt expected, ByteString bytes) {
        var issued = parse(manifest, bytes).issued();
        if (!expected.equals(issued.attempt())) throw invalid();
        return issued;
    }

    private record Parsed(PredecessorIssuance issued, int index) {}

    private static Parsed parse(StageImportManifest manifest, ByteString bytes) {
        try (var in = new DataInputStream(bytes.newInput())) {
            if (in.readUnsignedByte() != VERSION || !id(in).equals(manifest.importId())) throw invalid();
            int index = in.readUnsignedShort();
            if (index >= manifest.sources().size()) throw invalid();
            boolean cleanup = in.readBoolean();
            var eventId = id(in);
            long timestamp = in.readLong();
            String workerId = text(in);
            String host = text(in);
            int port = in.readUnsignedShort();
            if (in.readUnsignedShort() == 0) throw invalid();
            int size = in.readUnsignedShort();
            if (size > MAX_SEAL) throw invalid();
            var raw = new byte[size];
            in.readFully(raw);
            var seal = TaskAdmissionSealRequest.parseFrom(raw);
            var task = seal.getAttempt();
            var owner = task.getExecutionOwner();
            var worker = task.getWorkerExecutionIdentity();
            var digest = HexFormat.of().formatHex(seal.getCanonicalRequestChecksum().getDigest().toByteArray());
            var original = new Attempt(task.getQueryOrJobId(), task.getTaskId(), workerId,
                    worker.getAdmissionDomainId(), worker.getIncarnationId(), owner.getOwnerId(),
                    owner.getOwnerIncarnation(), owner.getFencingToken(), task.getControlEpoch(),
                    seal.getDeadlineEpochMs(), digest, manifest.publicationMode(), cleanup);
            if (in.read() != -1 || !manifest.executionId().equals(original.executionId())) throw invalid();
            var issuance = new OriginalIssuance(eventId, digest, raw);
            return new Parsed(new PredecessorIssuance(original, issuance, timestamp, host, port), index);
        } catch (IOException e) {
            throw new IllegalStateException("Invalid original Stage preparation", e);
        }
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Stage admission differs from the sealed request or original attempt");
    }
}
