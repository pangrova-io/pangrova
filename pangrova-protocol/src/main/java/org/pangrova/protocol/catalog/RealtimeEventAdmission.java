package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.UUID;

/** Only the sealed, bounded one-partition dispatch can own this event reservation. */
public final class RealtimeEventAdmission {
    private RealtimeEventAdmission() {}

    public static UUID checkpoint(String value) {
        String prefix = "stream:";
        if (!value.startsWith(prefix)) throw invalid();
        var checkpoint = UUID.fromString(value.substring(prefix.length()));
        if (!(prefix + checkpoint).equals(value)) throw invalid();
        return checkpoint;
    }

    public static ByteString selection(long term) {
        if (term <= 0) throw invalid();
        return SubmitTaskRequest.REALTIME_EVENT_PREFIX.concat(ByteString.copyFrom(
                ByteBuffer.allocate(Long.BYTES).putLong(term).array()));
    }

    /** Project the original without replicating the opaque SDK handle, credentials or data. */
    public static byte[] projection(TaskRequest task, long term) {
        var issuance = RealtimeEventTaskContract.inventory(task);
        var security = task.getSecurity();
        var extent = issuance.realtimeEventExtent();
        var checkpoint = checkpoint(extent.checkpointId());
        var cdc = task.getCdcIngest();
        var event = cdc.getRealtimeOutput();
        if (term <= 0 || !security.getTenantId().equals(issuance.tenantId()) || !issuance.provider().equals("lance")
                || !task.getAttempt().hasWorkerExecutionIdentity() || extent.ranges().size() != 1
                || !cdc.getCommitIntentId().equals(task.getAttempt().getTaskId()
                        + ":" + task.getAttempt().getPlanEpoch())
                || task.getSplitsCount() != 0 || task.getExecutionOptions().hasWrite()
                || !cdc.getSourceOwnershipEpoch().equals(Long.toString(extent.streamEpoch()))) {
            throw invalid();
        }
        var range = extent.ranges().get(0);
        var hex = HexFormat.of();
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            text(out, security.getTenantId());
            text(out, security.getPrincipal());
            text(out, extent.stream());
            text(out, issuance.targetTable());
            text(out, cdc.getTargetTableUuid());
            text(out, event.getEventStoreIncarnation());
            text(out, issuance.catalogIncarnation());
            text(out, extent.sourceProvider());
            text(out, extent.sourceIncarnation());
            text(out, range.topic());
            text(out, issuance.writeId());
            out.writeLong(checkpoint.getMostSignificantBits());
            out.writeLong(checkpoint.getLeastSignificantBits());
            out.writeLong(extent.streamEpoch());
            out.writeLong(term);
            out.writeLong(extent.maximumBytes());
            out.writeLong(issuance.catalogRevision());
            out.writeLong(issuance.baseSnapshotId());
            out.writeInt(range.partition());
            out.writeLong(range.start());
            out.writeLong(range.end());
            out.write(hex.parseHex(extent.acceptedMembership()));
            out.write(hex.parseHex(extent.acceptedManifestSha256()));
            event.getAcceptedBase().getExactRevisionScopeSha256().writeTo(out);
            var seal = CanonicalTaskAdmissionSeals.create(task);
            out.writeShort(seal.getSerializedSize());
            seal.writeTo(out);
            return bytes.toByteArray();
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        if (approval.size() < 12 || !approval.startsWith(SubmitTaskRequest.REALTIME_EVENT_PREFIX)) throw invalid();
        long term = approval.substring(4, 12).asReadOnlyByteBuffer().getLong();
        var commitment = Sha256Digests.sha256().digest(projection(task, term));
        var expected = selection(term).concat(field(task.getSecurity().getTenantId()))
                .concat(field(task.getSecurity().getPrincipal())).concat(ByteString.copyFrom(commitment));
        if (!approval.startsWith(expected) || approval.size() <= expected.size()) throw invalid();
        var seal = CanonicalTaskAdmissionSeals.create(task);
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        return seal;
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        var bytes = field(value).substring(Integer.BYTES);
        out.writeShort(bytes.size());
        bytes.writeTo(out);
    }

    private static ByteString field(String value) {
        var bytes = value.getBytes(StandardCharsets.UTF_8);
        if (value.isBlank() || bytes.length > 1024 || value.chars().anyMatch(Character::isISOControl)) throw invalid();
        return ByteString.copyFrom(ByteBuffer.allocate(4 + bytes.length).putInt(bytes.length).put(bytes).array());
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Changed original event task or stream checkpoint");
    }
}
