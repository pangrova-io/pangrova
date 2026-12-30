package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.CdcSourceRange;
import org.pangrova.protocol.v2.CdcWriteOperation;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.RealtimeEventOutputAllocation;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;

final class RealtimeEventWindowFixture {
    private RealtimeEventWindowFixture() {}

    static TaskRequest request(TaskAdmissionSealRequest original) {
        String membership = Sha256Digests.sha256Hex("membership");
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId("catalog-incarnation").setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var base = AcceptedSourceSnapshotRef.newBuilder().setCatalog(catalog).setTableId("events-id")
                .setTableGeneration(1).setDatasetUri("s3://bucket/db/events").setVersion(2)
                .setManifestRelativePath("_pangrova/prepared/" + membership + ".manifest")
                .setManifestSha256(ProtocolChecksums.sha256(new byte[]{2}))
                .setPhysicalSchemaSha256(ProtocolChecksums.sha256(new byte[]{3})).setSizeBytes(120)
                .setNamingScheme("V2").setMembershipId(membership).setTenantId("tenant")
                .setAcceptedOriginCatalogRevision(1)
                .setExactRevisionScopeSha256(ProtocolChecksums.sha256(new byte[]{4}).getDigest());
        var output = RealtimeEventOutputAllocation.newBuilder().setAcceptedBase(base)
                .setEventStoreIncarnation("official-event-directory")
                .setAllocationId("12345678-1234-4234-9234-123456789001").setQualifiedTarget("lake.db.events")
                .setCheckpointId("stream:12345678-1234-4234-9234-123456789002")
                .setAuthorizationScopeSha256(
                        ProtocolChecksums.sha256(new byte[]{5}).getDigest());
        var payload = ByteString.copyFromUtf8("fixture event handle");
        var handle = SerializedConnectorOutputHandle.newBuilder().setTypeUrl("fixture-event").setCodecVersion(1)
                .setPayload(payload).setPayloadChecksum(ProtocolChecksums.sha256(payload));
        var binding = CdcIngestBinding.newBuilder().setStreamId("stream").setTenantId("tenant")
                .setSourceOwnershipEpoch("1").setSourceProvider("kafka")
                .setSourceIncarnation("source-incarnation").setFormatId("canal-json")
                .setWrite(WriteOutputBinding.newBuilder().setConnector(
                        ConnectorWriteBinding.newBuilder().setCatalog(catalog).setOutputHandle(handle)))
                .setCommitIntentId(original.getAttempt().getTaskId() + ":" + original.getAttempt().getPlanEpoch())
                .setCommitIdentitySha256(ProtocolChecksums.sha256(new byte[]{6}))
                .setTargetTableUuid(base.getTableId()).setBaseSnapshotId(base.getVersion())
                .addAllowedOperations(CdcWriteOperation.CDC_WRITE_OPERATION_INSERT).setRealtimeOutput(output)
                .addRanges(CdcSourceRange.newBuilder().setTopic("orders").setPartition(0)
                        .setStartOffset(10).setEndOffset(14));
        return TaskRequest.newBuilder().setProtocol(original.getProtocol()).setAttempt(original.getAttempt())
                .setTaskKind(TaskKind.TASK_KIND_CDC_INGEST).setCdcIngest(binding)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setJvmHeapBytes(64L * 1024 * 1024).setNativeMemoryBytes(64L * 1024 * 1024)
                        .setObjectStoreReadBytes(512).setObjectStoreWriteBytes(512))
                .setDeadlineEpochMs(original.getDeadlineEpochMs()).build();
    }
}
