package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.persistence.file.api.importing.StageImportStore.FrozenNativeClaim;
import org.pangrova.protocol.meta.v1.StageImportChild;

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

/** Canonical placement only. A registered writer, a read receipt and an exact FILE projection are distinct. */
final class MetaStageNativePlacement {
    private MetaStageNativePlacement() {}

    static Optional<FrozenNativeClaim> selected(StageImportChild child) {
        if (child == null || child.getOriginalNativeClaim().isEmpty()) return Optional.empty();
        var raw = child.getOriginalNativeClaim();
        if (raw.size() > 2048) throw changed();
        try (var in = new DataInputStream(raw.newInput())) {
            if (in.readUnsignedByte() != 1) throw changed();
            var execution = id(in).toString();
            var originalRead = id(in);
            var rows = hash(in);
            var projection = hash(in);
            var evidence = hash(in);
            var inventory = hash(in);
            var worker = text(in);
            var registration = id(in);
            var process = id(in);
            var result = new FrozenNativeClaim(execution, originalRead, rows, projection, evidence, worker,
                    registration, process, inventory);
            if (in.read() != -1 || !execution.equals(child.getExecutionId())
                    || !rows.equals(MetaStageChildCommits.hex(child.getRowsSha256()))
                    || !raw.equals(encode(result))) throw changed();
            return Optional.of(result);
        } catch (IOException failure) {
            throw new IllegalStateException("Malformed original Stage native placement", failure);
        }
    }

    static ByteString encode(FrozenNativeClaim claim) {
        var buffer = ByteString.newOutput();
        try (var out = new DataOutputStream(buffer)) {
            out.writeByte(1);
            id(out, UUID.fromString(claim.childExecutionId()));
            id(out, claim.readIssuanceId());
            var hex = HexFormat.of();
            for (String hash : java.util.List.of(claim.rowManifestSha256(), claim.physicalProjectionSha256(),
                    claim.qualificationSha256(), claim.workerInventorySha256())) {
                out.write(hex.parseHex(hash));
            }
            text(out, claim.workerId());
            id(out, claim.workerAdmissionDomainId());
            id(out, claim.workerIncarnationId());
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        if (buffer.size() > 2048) throw changed();
        return buffer.toByteString();
    }

    private static String hash(DataInputStream in) throws IOException {
        byte[] result = new byte[32];
        in.readFully(result);
        return HexFormat.of().formatHex(result);
    }
}
