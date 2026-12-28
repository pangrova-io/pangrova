package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ScheduledQualityCursor;
import org.pangrova.protocol.meta.v1.ScheduledQualityScan;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Expiry index order is signed time followed by the exact UTF-8 execution ID. */
final class ScheduledQualityRecoveryCodec {
    private static final int CLOSE_EXPIRED_SCHEDULED_QUALITY = 14;
    private static final ByteString NIL_EVENT = ByteString.copyFrom(new byte[16]);
    private static final ByteString EMPTY_DIGEST = ByteString.copyFrom(new byte[32]);

    private ScheduledQualityRecoveryCodec() {}

    static void encode(DataOutputStream out, ExecutionOwnerMutationRequest request) throws IOException {
        var action = request.getCloseExpiredScheduledQuality();
        require(action.getMaintenanceEpoch() > 0, "Missing recovery maintenance epoch");
        out.writeByte(CLOSE_EXPIRED_SCHEDULED_QUALITY);
        out.writeLong(action.getMaintenanceEpoch());
        out.writeBoolean(action.hasAfter());
        if (action.hasAfter()) {
            var cursor = action.getAfter();
            Instant time = cursorTime(cursor, request);
            out.writeLong(time.getEpochSecond());
            out.writeInt(time.getNano());
            out.writeShort(cursor.getExecutionIdBytes().size());
            cursor.getExecutionIdBytes().writeTo(out);
        }
    }

    static void requirePage(ExecutionOwnerMutationRequest original, ExecutionOwnerMutationReceipt receipt) {
        var action = original.getCloseExpiredScheduledQuality();
        require(receipt.hasScheduledQuality() && receipt.getAppliedRevision() > action.getMaintenanceEpoch(),
                "Missing recovery page or invalid maintenance revision");
        var page = receipt.getScheduledQuality();
        require(page.hasClosed(), "Empty scans must not issue durable receipts");
        var closed = page.getClosed();
        AnchorIdentity.requireOrdinaryExecution(closed.getExecutionId());
        require(closed.getEventId().size() == NIL_EVENT.size() && !closed.getEventId().equals(NIL_EVENT)
                && closed.getDraftSha256().size() == EMPTY_DIGEST.size()
                && !closed.getDraftSha256().equals(EMPTY_DIGEST)
                && closed.getVerifiedRevision() > 0 && closed.getVerifiedRevision() < receipt.getAppliedRevision(),
                "Invalid closed scheduled event");
        if (page.hasNext()) {
            requireAdvance(original, page.getNext());
            require(closed.getExecutionId().equals(page.getNext().getExecutionId()),
                    "Cursor skipped the closed execution");
        }
    }

    static void requireScan(ExecutionOwnerMutationRequest original, ScheduledQualityScan scan) {
        require(original.hasCloseExpiredScheduledQuality()
                && scan.getOperationId().equals(original.getOperationId())
                && CoordinatorMembershipIntentCodec.digestEquals(scan.getIntentSha256(), original.getIntentSha256())
                && scan.getAppliedRevision() > original.getCloseExpiredScheduledQuality().getMaintenanceEpoch(),
                "Different scheduled recovery scan");
        if (scan.hasNext()) requireAdvance(original, scan.getNext());
    }

    private static void requireAdvance(ExecutionOwnerMutationRequest original, ScheduledQualityCursor next) {
        var action = original.getCloseExpiredScheduledQuality();
        Instant time = cursorTime(next, original);
        if (action.hasAfter()) {
            var after = action.getAfter();
            int order = cursorTime(after, original).compareTo(time);
            require(order < 0 || order == 0 && Arrays.compareUnsigned(
                    after.getExecutionIdBytes().toByteArray(), next.getExecutionIdBytes().toByteArray()) < 0,
                    "Non-advancing scheduled recovery page");
        }
    }

    private static Instant cursorTime(ScheduledQualityCursor cursor, ExecutionOwnerMutationRequest original) {
        AnchorIdentity.requireOrdinaryExecution(cursor.getExecutionId());
        require(cursor.hasEligibleAfter(), "Missing scheduled expiry time");
        Instant time = MetaWireCodec.decodeInstant(cursor.getEligibleAfter());
        ExecutionOwnerIntentCodec.requireMicros(time);
        require(time.isBefore(MetaWireCodec.decodeInstant(original.getAbsoluteDeadline())),
                "Scheduled recovery cursor exceeds operation deadline");
        return time;
    }
}
