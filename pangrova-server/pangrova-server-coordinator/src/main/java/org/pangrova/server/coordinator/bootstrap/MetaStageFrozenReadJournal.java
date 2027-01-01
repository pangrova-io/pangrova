package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess.FrozenReadIdentity;
import org.pangrova.file.api.importing.StageImportAccess.FrozenReadIssue;
import org.pangrova.file.api.importing.StageImportAccess.OriginalIssuance;
import org.pangrova.metastore.client.StageImportAuthorityClient.Phase;
import org.pangrova.persistence.file.api.importing.StageFrozenReads.Original;
import org.pangrova.persistence.file.api.importing.StageImportStore.FrozenReadObservation;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.id;
import static org.pangrova.server.coordinator.bootstrap.MetaStageImportSubmission.text;
import static org.pangrova.server.coordinator.bootstrap.MetaStageReservation.changed;

/** The original read issuance and terminal receipt in the owned Stage row, not a second SQL task or a cache. */
record MetaStageFrozenReadJournal(MetaStageImportIntents requests, MetaStageImportIntents.Request row,
        ExecutionAnchor owner) {
    private static final int SCHEDULED = 1;
    static final int CLAIMED = 2;
    static final int JOINED = 3;
    static final int STOPPED_BEFORE = 4;
    static final int STOPPED_AFTER = 5;
    private static final int MAX_BYTES = 72 * 1024;
    record Retained(ByteString original, FrozenReadIssue issue, String rows, int phase, long bytes) {}

    private static void hash(DataOutputStream out, String value) throws IOException {
        Sha256Digests.requireSha256(value, "Stage identity");
        out.write(HexFormat.of().parseHex(value));
    }

    private static String hash(DataInputStream in) throws IOException {
        byte[] digest = new byte[32];
        in.readFully(digest);
        return HexFormat.of().formatHex(digest);
    }

    private static ByteString encode(Encoder writer) {
        var bytes = ByteString.newOutput();
        try (var out = new DataOutputStream(bytes)) {
            writer.write(out);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        if (bytes.size() > MAX_BYTES) throw changed();
        return bytes.toByteString();
    }

    @FunctionalInterface
    private interface Encoder { void write(DataOutputStream out) throws IOException; }

    void issue(String rows, Original issuance) {
        var manifest = row.job().manifest().orElseThrow();
        var issue = issuance.issue();
        var event = FrozenReadIdentity.issue(manifest.importId(), manifest.sha256(), rows);
        if (!event.equals(issue.original().eventId()) || !issue.taskId().equals(FrozenReadIdentity.task(event))) {
            throw changed();
        }
        var blob = encode(out -> {
            out.writeByte(1);
            id(out, manifest.importId());
            id(out, event);
            hash(out, manifest.sha256());
            hash(out, rows);
            out.writeLong(issue.maxReadBytes());
            out.writeLong(issuance.timestampMs());
            hash(out, issuance.acceptanceSha256());
            hash(out, issuance.inventorySha256());
            text(out, issue.workerId(), issuance.host());
            out.writeShort(issuance.httpPort());
            out.writeShort(issuance.copyTlsPort());
            byte[] seal = issue.original().admissionSeal();
            out.writeInt(seal.length);
            out.write(seal);
        });
        var existing = read();
        if (existing.isPresent()) {
            var prior = existing.orElseThrow();
            // A lost issuance acknowledgement may only confirm the same live, unclaimed original.
            // The coordinator never redispatches a pending operation, and the worker claims it with CAS.
            if (prior.phase() == SCHEDULED && prior.original().equals(blob)
                    && row.stored().publication().originalFrozenReadLive()) return;
            throw changed();
        }
        requests.publication(row, owner, Phase.FROZEN_READ, encode(out -> {
            out.writeByte(SCHEDULED);
            out.writeInt(blob.size());
            blob.writeTo(out);
        }));
    }

    Optional<Retained> read() {
        var publication = row.stored().publication();
        var original = row.job().manifest().orElseThrow();
        if (publication.frozen().isEmpty() || publication.child() == null) throw changed();
        return decode(original, publication.child(), publication.originalFrozenRead());
    }

    static Optional<Retained> decode(org.pangrova.file.api.importing.StageImportManifest original,
            org.pangrova.protocol.meta.v1.StageImportChild child, ByteString body) {
        if (body.isEmpty()) return Optional.empty();
        if (body.size() > MAX_BYTES) throw changed();
        try (var in = new DataInputStream(body.newInput())) {
            if (in.readUnsignedByte() != 1) throw changed();
            int phase = in.readUnsignedByte();
            long bytes = in.readLong();
            int length = in.readInt();
            if (length <= 0 || length > MAX_BYTES || length != in.available()) throw changed();
            var raw = ByteString.readFrom(in);
            try (var r = new DataInputStream(raw.newInput())) {
                if (r.readUnsignedByte() != 1 || !id(r).equals(original.importId())) throw changed();
                UUID event = id(r);
                if (!hash(r).equals(original.sha256())) throw changed();
                String rows = hash(r);
                if (!rows.equals(MetaStageChildCommits.hex(child.getRowsSha256()))
                        || !event.equals(FrozenReadIdentity.issue(original.importId(), original.sha256(), rows))) {
                    throw changed();
                }
                long budget = r.readLong();
                long time = r.readLong();
                hash(r);
                hash(r);
                String worker = text(r);
                text(r);
                int port = r.readUnsignedShort();
                int tls = r.readUnsignedShort();
                int n = r.readInt();
                if (time <= 0 || port == 0 || tls == 0 || n <= 0 || n > 65_536 || n != r.available()
                        || phase < SCHEDULED || phase > STOPPED_AFTER || bytes < 0 || bytes > budget
                        || phase != JOINED && bytes != 0) throw changed();
                var seal = r.readNBytes(n);
                var parsed = TaskAdmissionSealRequest.parseFrom(seal);
                String task = FrozenReadIdentity.task(event);
                if (!task.equals(parsed.getAttempt().getTaskId())
                        || !original.executionId().equals(parsed.getAttempt().getQueryOrJobId())) throw changed();
                var proof = new OriginalIssuance(event,
                        HexFormat.of().formatHex(parsed.getCanonicalRequestChecksum().getDigest().toByteArray()), seal);
                return Optional.of(new Retained(raw, new FrozenReadIssue(worker, task, budget, proof), rows, phase, bytes));
            }
        } catch (IOException invalid) {
            throw new IllegalStateException("Invalid original frozen Stage journal", invalid);
        }
    }

    Retained original(FrozenReadIssue issue) {
        return read().filter(record -> record.issue().equals(issue)).orElseThrow(MetaStageReservation::changed);
    }

    void transition(FrozenReadIssue issue, int to, long bytes) {
        var prior = original(issue);
        if (to != CLAIMED && prior.phase() == to && prior.bytes() == bytes) return;
        if (prior.phase() != (to == CLAIMED ? SCHEDULED : CLAIMED)) throw changed();
        var hash = Sha256Digests.sha256();
        hash.update(prior.original().asReadOnlyByteBuffer());
        requests.publication(row, owner, Phase.FROZEN_READ, encode(out -> {
            out.writeByte(to);
            out.write(hash.digest());
            if (to == JOINED) out.writeLong(bytes);
        }));
    }

    FrozenReadObservation observation() {
        var result = read();
        if (result.isEmpty()) return new FrozenReadObservation.Absent();
        var selected = result.orElseThrow();
        var event = selected.issue().original().eventId();
        var worker = selected.issue().workerId();
        return switch (selected.phase()) {
            case SCHEDULED, CLAIMED -> new FrozenReadObservation.Pending(event, worker);
            case JOINED -> new FrozenReadObservation.Joined(event, worker, selected.bytes(), selected.rows());
            case STOPPED_BEFORE -> new FrozenReadObservation.StoppedBeforeStorage(event, worker);
            case STOPPED_AFTER -> new FrozenReadObservation.StoppedAfterStorageJoined(event, worker);
            default -> throw changed();
        };
    }
}
