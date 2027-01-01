package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.RealtimeEventOutputCodec;
import org.pangrova.protocol.v2.RealtimeEventOutputAllocation;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.HexFormat;
import java.util.List;

/** Durable CDC event task issuance and its publication authority. */
public final class RealtimeEventTaskContract {
    private RealtimeEventTaskContract() {}

    /** Projects the original admitted event task into the existing durable physical issuance inventory. */
    public static PhysicalWriteIssuance inventory(TaskRequest request) {
        var cdc = request.getCdcIngest();
        var allocation = RealtimeEventOutputCodec.requireTask(request);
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
            var output = RealtimeEventOutputCodec.encode(claim.allocation(), connector.getCatalog(), target,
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
            var base = RealtimeEventOutputCodec.requireTask(request).acceptedBase();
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
        public String eventStoreIncarnation() {
            return request.getCdcIngest().getRealtimeOutput().getEventStoreIncarnation();
        }
        public String executionId() { return request.getAttempt().getQueryOrJobId(); }
        public String taskId() { return request.getAttempt().getTaskId(); }
        public String principal() { return request.getSecurity().getPrincipal(); }
        public long deadlineEpochMs() { return request.getDeadlineEpochMs(); }

        public void requireFragment(RealtimeEventStageReceipts.Fragment fragment) {
            RealtimeEventStageReceipts.requireTemplate(request, fragment.wire());
        }
    }

}
