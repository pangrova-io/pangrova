package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.RealtimeEventOutputAllocation;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** Exact event output projection shared by Coordinator and the bound Worker, not a write grant. */
public final class RealtimeEventTaskContract {
    private RealtimeEventTaskContract() {}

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
    /** Projects the original admitted event task into the existing durable physical issuance inventory. */
    public static PhysicalWriteIssuance inventory(TaskRequest request) {
        var cdc = request.getCdcIngest();
        var allocation = requireTask(request);
        var base = allocation.acceptedBase();
        var output = cdc.getRealtimeOutput();
        var connector = cdc.getWrite().getConnector();
        var catalog = connector.getCatalog();
        var hex = HexFormat.of();
        String generation = hex.formatHex(CanonicalTaskAdmissionSeals.digest(request));
        String prefix = base.datasetUri() + "/" + allocation.stagingPrefix() + "/attempt-" + generation;
        long maximum = Math.min(request.getResourceGrant().getObjectStoreWriteBytes(),
                request.getResourceGrant().getObjectStoreReadBytes());
        var extent = new PhysicalWriteIssuance.RealtimeEventExtent(cdc.getStreamId(), output.getCheckpointId(),
                Long.parseLong(cdc.getSourceOwnershipEpoch()), cdc.getSourceProvider(), cdc.getSourceIncarnation(),
                base.membershipId(), hex.formatHex(base.manifestSha256()),
                hex.formatHex(output.getAuthorizationScopeSha256().toByteArray()), maximum,
                cdc.getRangesList().stream().map(range -> new PhysicalWriteIssuance.SourceInterval(range.getTopic(),
                        range.getPartition(), range.getStartOffset(), range.getEndOffset())).toList());
        return new PhysicalWriteIssuance(cdc.getTenantId(), catalog.getConnectorProvider(), catalog.getCatalogName(),
                catalog.getCatalogIncarnationId(), catalog.getCatalogRevision(), output.getQualifiedTarget(),
                hex.formatHex(connector.getOutputHandle().getPayloadChecksum().getDigest().toByteArray()),
                base.version(), allocation.writeId().toString(), generation, prefix,
                hex.formatHex(ProtocolChecksums.sha256(output.toByteArray()).getDigest().toByteArray()),
                List.of(), null, extent);
    }


    /** Reconstructs only the actual original journal output, independently of the current publisher process. */
    public static PublicationOutput publication(RealtimeEventPublicationAuthority.Claim claim, String target) {
        var context = claim.context();
        try {
            var serialized = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(context.writeOutputBinding());
            if (!serialized.hasConnector() || !java.util.Arrays.equals(
                    serialized.toByteArray(), context.writeOutputBinding())) {
                throw new IllegalArgumentException("Realtime journal has no exact canonical connector output");
            }
            var connector = serialized.getConnector();
            var output = encode(claim.allocation(), connector.getCatalog(), target,
                    context.cdcSource().sourceEpoch(), context.authorizationReceipt().authorizationScope());
            var hex = HexFormat.of();
            return new PublicationOutput(output,
                    hex.formatHex(connector.getOutputHandle().getPayloadChecksum().getDigest().toByteArray()),
                    hex.formatHex(ProtocolChecksums.sha256(output.toByteArray()).getDigest().toByteArray()));
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original realtime journal output", malformed);
        }
    }

    public static final class PublicationOutput {
        private final RealtimeEventOutputAllocation wire;
        private final String outputHandleSha256;
        private final String allocationSha256;

        private PublicationOutput(RealtimeEventOutputAllocation wire, String outputHandleSha256,
                String allocationSha256) {
            this.wire = wire;
            this.outputHandleSha256 = outputHandleSha256;
            this.allocationSha256 = allocationSha256;
        }

        public RealtimeEventOutputAllocation wire() { return wire; }
        public String outputHandleSha256() { return outputHandleSha256; }
        public String allocationSha256() { return allocationSha256; }
        public String authorizationSha256() {
            return HexFormat.of().formatHex(wire.getAuthorizationScopeSha256().toByteArray());
        }
    }

    /** The original authoritative task is decoded at the protocol edge, not by the persistence driver. */
    public static Issued issued(TaskRequest original, WorkerExecutionIdentity worker,
            CatalogObjectMembership.Scope scope) {
        return new Issued(original, worker, scope);
    }

    /** Neutral, exact, immutable catalog-owner projection of the real issued task and authenticated Worker. */
    public static final class Issued {
        private final TaskRequest request;
        private final WorkerExecutionIdentity worker;
        private final CatalogObjectMembership.Scope scope;
        private final PhysicalWriteIssuance inventory;
        private final byte[] seal;

        private Issued(TaskRequest request, WorkerExecutionIdentity worker, CatalogObjectMembership.Scope scope) {
            var base = requireTask(request).acceptedBase();
            if (!request.getAttempt().getWorkerExecutionIdentity().equals(worker.toProto())
                    || !scope.tableRoot().equals(base.datasetUri())
                    || !scope.namespaceId().equals(base.exactRevisionScopeSha256())) {
                throw new IllegalArgumentException(
                        "Event stage requires the exact original Worker and accepted storage");
            }
            this.request = request;
            this.worker = worker;
            this.scope = scope;
            inventory = RealtimeEventTaskContract.inventory(request);
            seal = CanonicalTaskAdmissionSeals.create(request).toByteArray();
        }

        public String workerAdmissionDomainId() { return worker.admissionDomainId(); }
        public String workerIncarnationId() { return worker.incarnationId(); }
        public CatalogObjectMembership.Scope scope() { return scope; }
        public PhysicalWriteIssuance inventory() { return inventory; }
        public byte[] seal() { return seal.clone(); }
        public String fingerprint() { return Sha256Digests.sha256Hex(seal); }
        public String targetTableId() { return request.getCdcIngest().getTargetTableUuid(); }
        public String executionId() { return request.getAttempt().getQueryOrJobId(); }
        public String taskId() { return request.getAttempt().getTaskId(); }
        public String principal() { return request.getSecurity().getPrincipal(); }
        public long deadlineEpochMs() { return request.getDeadlineEpochMs(); }

        public void requireFragment(RealtimeEventStageReceipts.Fragment fragment) {
            RealtimeEventStageReceipts.requireTemplate(request, fragment.wire());
        }
    }

}
