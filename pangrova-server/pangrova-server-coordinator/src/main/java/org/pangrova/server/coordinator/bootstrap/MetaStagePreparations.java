package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.coordinator.file.importing.StageImportPreparationDispatcher.PreparationJournal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess.Attempt;
import org.pangrova.file.api.importing.StageImportAccess.OriginalIssuance;
import org.pangrova.file.api.importing.StageImportAccess.PredecessorIssuance;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.security.api.identity.UserIdentity;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.HexFormat;
import java.util.Objects;

import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.id;
import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.text;

/** Original private admissions under the Stage parent, independent of SQL local-output windows. */
final class MetaStagePreparations implements PreparationJournal {
    private static final int VERSION = 1;
    private static final int MAX_SEAL = 6144;
    private static final int MAX_PORT = 65535;
    private final MetaStageImportIntents requests;

    MetaStagePreparations(MetaStageImportIntents requests) {
        this.requests = Objects.requireNonNull(requests);
    }

    @Override
    public void reserve(StageImportManifest manifest, StageImportManifest.Source source, Attempt attempt,
            TaskStateEvent event, int copyTlsPort, UserIdentity actor, ExecutionAnchor anchor) {
        var row = current(manifest, actor, anchor);
        if (!anchor.ownerId().equals(attempt.ownerId()) || !anchor.ownerIncarnation().equals(attempt.ownerIncarnation())
                || anchor.fencingToken() != attempt.fencingToken()) {
            throw invalid();
        }
        requests.reserve(row, anchor, encode(manifest, source, attempt, event, copyTlsPort));
    }

    @Override
    public PredecessorIssuance predecessor(StageImportManifest manifest, Attempt attempt,
            UserIdentity actor, ExecutionAnchor anchor) {
        var row = current(manifest, actor, anchor);
        return decode(manifest, attempt, requests.preparation(row, anchor, attempt.taskId()));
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
        try (var in = new DataInputStream(bytes.newInput())) {
            if (in.readUnsignedByte() != VERSION || !id(in).equals(manifest.importId())
                    || in.readUnsignedShort() >= manifest.sources().size() || in.readBoolean() != expected.cleanupOnly()
                    || !manifest.executionId().equals(expected.executionId())
                    || manifest.publicationMode() != expected.publicationMode()) {
                throw invalid();
            }
            var eventId = id(in);
            long timestamp = in.readLong();
            if (!expected.workerId().equals(text(in))) throw invalid();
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
            var original = new Attempt(task.getQueryOrJobId(), task.getTaskId(), expected.workerId(),
                    worker.getAdmissionDomainId(), worker.getIncarnationId(), owner.getOwnerId(),
                    owner.getOwnerIncarnation(), owner.getFencingToken(), task.getControlEpoch(),
                    seal.getDeadlineEpochMs(), digest, manifest.publicationMode(), expected.cleanupOnly());
            if (in.read() != -1 || !expected.equals(original)) throw invalid();
            return new PredecessorIssuance(original, new OriginalIssuance(eventId, digest, raw), timestamp, host, port);
        } catch (IOException e) {
            throw new IllegalStateException("Invalid original Stage preparation", e);
        }
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Stage admission differs from the sealed request or original attempt");
    }
}
