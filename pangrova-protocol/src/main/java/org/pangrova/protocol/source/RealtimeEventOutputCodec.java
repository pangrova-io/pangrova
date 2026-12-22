package org.pangrova.protocol.source;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.RealtimeEventOutputAllocation;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.UUID;

/** Wire representation of an original CDC event output and its bounded storage grant. */
public final class RealtimeEventOutputCodec {
    private RealtimeEventOutputCodec() {}

    /** Projects the exact connector allocation and original admitted authorization digest. */
    public static RealtimeEventOutputAllocation encode(RealtimeCdcEventAllocation allocation,
            CatalogExecutionBinding catalog, String target, String checkpointId, byte[] authorization) {
        return RealtimeEventOutputAllocation.newBuilder()
                .setAcceptedBase(SourceSnapshotCodec.encode(allocation.acceptedBase(), catalog))
                .setEventStoreIncarnation(allocation.eventStoreIncarnation())
                .setAllocationId(allocation.writeId().toString()).setQualifiedTarget(target)
                .setCheckpointId(checkpointId)
                .setAuthorizationScopeSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(authorization))).build();
    }

    /** Reopens the original typed output identity without acquiring any write authority. */
    public static RealtimeCdcEventAllocation require(CdcIngestBinding cdc) {
        if (!cdc.hasRealtimeOutput() || !cdc.getWrite().hasConnector()) {
            throw new IllegalArgumentException("Event output requires its original connector binding");
        }
        var event = cdc.getRealtimeOutput();
        var connector = cdc.getWrite().getConnector();
        var catalog = connector.getCatalog();
        UUID allocation = UUID.fromString(event.getAllocationId());
        var base = SourceSnapshotCodec.decode(event.getAcceptedBase(), catalog);
        if (!event.getUnknownFields().asMap().isEmpty()
                || !allocation.toString().equals(event.getAllocationId())
                || !base.tenant().equals(cdc.getTenantId()) || !base.tableId().equals(cdc.getTargetTableUuid())
                || base.version() != cdc.getBaseSnapshotId() || event.getCheckpointId().isBlank()
                || event.getAuthorizationScopeSha256().size() != 32
                || !event.getQualifiedTarget().startsWith(
                        catalog.getCatalogName() + ".") || event.getQualifiedTarget().length() > 512) {
            throw new IllegalArgumentException("Event allocation differs from the original admitted CDC target");
        }
        return new RealtimeCdcEventAllocation(base, event.getEventStoreIncarnation(), allocation);
    }

    /** Validates the original task grant and its exact qualified storage reference. */
    public static RealtimeCdcEventAllocation requireTask(TaskRequest request) {
        var allocation = require(request.getCdcIngest());
        var grant = request.getResourceGrant();
        long max = 256L * 1024 * 1024;
        if (request.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_CDC_INGEST
                || grant.getObjectStoreReadBytes() <= 0 || grant.getObjectStoreReadBytes() > max
                || grant.getObjectStoreWriteBytes() <= 0 || grant.getObjectStoreWriteBytes() > max
                || allocation.acceptedBase().exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalArgumentException("Event task requires independently admitted bounded exact storage I/O");
        }
        return allocation;
    }

    /** Compares the actual decoded connector output with the original task. */
    public static void requireOriginalHandle(CdcIngestBinding cdc, RealtimeCdcEventAllocation actual) {
        var expected = require(cdc);
        if (!expected.matchesAcceptedBase(actual.acceptedBase()) || !expected.writeId().equals(actual.writeId())
                || !expected.eventStoreIncarnation().equals(actual.eventStoreIncarnation())) {
            throw new IllegalStateException("Decoded event handle differs from the original task allocation");
        }
    }

    /** Computes a private content-addressed name only within the original staging extent. */
    public static String fragmentPath(RealtimeCdcEventAllocation allocation, String requestSha256, String sha256) {
        if (!Sha256Digests.isSha256Hex(requestSha256) || !Sha256Digests.isSha256Hex(sha256)) {
            throw new IllegalArgumentException("Event fragment requires exact original task and content digests");
        }
        return allocation.stagingPrefix() + "/attempt-" + requestSha256 + "/fragment-" + sha256 + ".arrow";
    }
}
