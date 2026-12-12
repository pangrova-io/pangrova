package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcEventIdentity;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange;
import org.pangrova.connector.api.data.RealtimeCdcEventStage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.RealtimeEventOutputCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.CdcSourceRange;
import org.pangrova.protocol.v2.CdcWriteOperation;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.RealtimeEventStageReceipt;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class RealtimeEventStageReceiptsTest {
    static final String ROOT = "s3://bucket/db/events";
    static final String SCOPE = Sha256Digests.sha256Hex("original-scope");
    static final CdcSourceIncarnation SOURCE = new CdcSourceIncarnation("fixture", "source-incarnation");
    static final UUID SHARD = CdcEventIdentity.shardId(SOURCE, "orders", 0);

    @Test
    void completeDecodedEnvelopeCountsMatchTwoOriginalIntervalsAndOrderedPhysicalFragments() {
        var request = task();
        var first = fragment(request, 10, 11, 2, "first");
        var second = fragment(request, 12, 13, 1, "second");
        var third = fragment(request, 17, 18, 2, "third");
        var evidence = new CdcCommitEventTimeEvidence("fixture", List.of(
                interval(10, 14, 2, 3), interval(17, 20, 1, 2)));
        assertThat(RealtimeEventStageReceipts.requireCompletedTask(request,
                List.of(first.toByteArray(), second.toByteArray(), third.toByteArray()), evidence))
                .containsExactly(first, second, third);
    }

    @Test
    void completelyTraversedEmptyTaskRetainsOneExplicitResult() {
        var request = task();
        var empty = RealtimeEventStageReceipts.empty(request);
        var observed = new CdcCommitEventTimeEvidence("fixture", List.of(
                interval(10, 14, 0, 0), interval(17, 20, 0, 0)));
        assertThat(RealtimeEventStageReceipts.requireCompletedTask(request, List.of(empty.toByteArray()), observed))
                .containsExactly(empty);
    }

    private static CdcCommitEventTimeEvidence.RangeEvidence interval(long start, long end, long records, long rows) {
        return new CdcCommitEventTimeEvidence.RangeEvidence(new OffsetRange("orders", 0, start, end),
                records, 0, rows, rows, Optional.empty(), Optional.empty());
    }

    private static RealtimeEventStageReceipt fragment(TaskRequest task, long start, long end, int rows,
            String content) {
        byte[] payload = content.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        var original = RealtimeEventStageReceipts.template(task,
                new RealtimeCdcEventStage.Batch(SOURCE, "orders", 0, SHARD, start, end, rows, payload));
        var revision = new ExactObjectRevision(StorageType.S3, SCOPE,
                "db/events/" + original.getRelativePath(), "v-" + start, payload.length);
        return RealtimeEventStageReceipts.completed(task, original, revision);
    }

    private static TaskRequest task() {
        String membership = Sha256Digests.sha256Hex("membership");
        var base = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-incarnation", 1),
                "tenant", "events-id", 1, ROOT, 2, "_pangrova/prepared/" + membership + ".manifest",
                new byte[32], new byte[32], 120, "V2", membership, 1, SCOPE);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId("catalog-incarnation").setCatalogRevision(1).setConnectorProvider("lance")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var handle = SerializedConnectorOutputHandle.newBuilder().setTypeUrl("fixture-event").setCodecVersion(1)
                .setPayload(ByteString.copyFromUtf8("fixture event handle"))
                .setPayloadChecksum(ProtocolChecksums.sha256(ByteString.copyFromUtf8("fixture event handle")));
        var allocation = new RealtimeCdcEventAllocation(base, "official-event-directory", UUID.randomUUID());
        var binding = CdcIngestBinding.newBuilder().setStreamId("stream").setTenantId("tenant")
                .setSourceOwnershipEpoch("1").setSourceProvider(SOURCE.provider())
                .setSourceIncarnation(SOURCE.incarnation()).setFormatId("fixture")
                .setWrite(WriteOutputBinding.newBuilder().setConnector(
                        ConnectorWriteBinding.newBuilder().setCatalog(catalog).setOutputHandle(handle)))
                .setCommitIntentId("intent").setCommitIdentitySha256(ProtocolChecksums.sha256(new byte[]{2}))
                .setTargetTableUuid(base.tableId()).setBaseSnapshotId(base.version())
                .addAllowedOperations(CdcWriteOperation.CDC_WRITE_OPERATION_INSERT)
                .setRealtimeOutput(RealtimeEventOutputCodec.encode(allocation, catalog, "lake.db.events",
                        "checkpoint", new byte[]{3}))
                .addRanges(CdcSourceRange.newBuilder().setTopic("orders").setPartition(0)
                        .setStartOffset(10).setEndOffset(14))
                .addRanges(CdcSourceRange.newBuilder().setTopic("orders").setPartition(0)
                        .setStartOffset(17).setEndOffset(20));
        var worker = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("execution").setTaskId("task")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1).setWorkerExecutionIdentity(worker.toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("owner-process").setFencingToken(1));
        return TaskRequest.newBuilder().setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_CDC_INGEST).setCdcIngest(binding)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1)
                        .setJvmHeapBytes(64L * 1024 * 1024).setNativeMemoryBytes(64L * 1024 * 1024)
                        .setObjectStoreReadBytes(512).setObjectStoreWriteBytes(512))
                .setDeadlineEpochMs(System.currentTimeMillis() + 60_000).build();
    }
}
