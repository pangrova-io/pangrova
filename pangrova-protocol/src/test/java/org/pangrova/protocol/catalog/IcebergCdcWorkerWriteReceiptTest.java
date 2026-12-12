package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.IcebergCdcSlotKind;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.CdcIngestBinding;
import org.pangrova.protocol.v2.CdcSourceRange;
import org.pangrova.protocol.v2.CdcWriteOperation;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergCdcWorkerWriteReceiptTest {
    @Test
    void retainsActualOriginalTwoRolesAndExplicitEmptyWithinTheSameCanonicalTask() {
        var catalog = new SourceCatalogDeployment("lake", "00000000-0000-0000-0000-000000000003", 1);
        var table = UUID.fromString("00000000-0000-0000-0000-000000000004");
        var payload = ByteString.copyFromUtf8("original-cdc-merge");
        var output = WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                .setCatalog(CatalogExecutionBinding.newBuilder().setConnectorProvider("iceberg")
                        .setCatalogName(catalog.catalog()).setCatalogIncarnationId(catalog.incarnation())
                        .setCatalogRevision(catalog.revision()))
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setPayload(payload)
                        .setPayloadChecksum(ProtocolChecksums.sha256(payload)))).build();
        var builder = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_CDC_INGEST,
                new byte[0]).clearSubstraitPlanChecksum().setCdcIngest(CdcIngestBinding.newBuilder()
                        .setStreamId("stream").setTenantId("tenant").setSourceOwnershipEpoch("7")
                        .setSourceIncarnation("physical").setSourceProvider("kafka").setFormatId("debezium-json")
                        .setCommitIntentId("commit").setTargetTableUuid(table.toString()).setBaseSnapshotId(42)
                        .addAllowedOperations(CdcWriteOperation.CDC_WRITE_OPERATION_UPDATE)
                        .setCommitIdentitySha256(ProtocolChecksums.sha256(new byte[] {1, 2, 3}))
                        .setWrite(output).addRanges(CdcSourceRange.newBuilder().setTopic("events").setPartition(0)
                                .setStartOffset(10).setEndOffset(12)));
        builder.setAttempt(builder.getAttempt().toBuilder().setWorkerExecutionIdentity(
                WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                        .setIncarnationId("00000000-0000-0000-0000-000000000002")));
        var request = builder.build();
        var scope = new CatalogObjectMembership.Scope("a".repeat(64), "oss://fixture-bucket/warehouse/db/docs");
        var base = new IcebergIssuedWrite(CanonicalTaskAdmissionSeals.create(request), catalog, "tenant", "db",
                "docs", table, 42, StorageType.OSS, scope,
                IcebergIssuedWrite.originalOutputHandleSha256(output.toByteArray()));
        var allocation = IcebergCdcIssuedWrite.forTask(base, request);
        var source = new CdcSourceCommitIdentity("stream", "checkpoint",
                List.of(new CdcSourceCommitIdentity.OffsetRange("events", 0, 10, 12)),
                Optional.empty(), Optional.empty(), Optional.of(new CdcSourceIncarnation("kafka", "physical")));
        var receipts = allocation.uris().stream().map(uri -> new CatalogObjectMembership.ExactReceipt(uri,
                new ExactObjectRevision(StorageType.OSS, scope.namespaceId(),
                        URI.create(uri).getRawPath().substring(1), "version-1", 4), "c".repeat(64))).toList();
        var outputs = List.of(new IcebergCdcWorkerWriteReceipt.Output(IcebergCdcSlotKind.DATA, receipts.get(0)),
                new IcebergCdcWorkerWriteReceipt.Output(IcebergCdcSlotKind.POSITION_DELETE, receipts.get(1)));
        var receipt = IcebergCdcWorkerWriteReceipt.issued(request, allocation, outputs,
                "{\"operation\":\"CDC_MERGE\",\"dataFiles\":[{}],\"deleteFiles\":[{}]}".getBytes(StandardCharsets.UTF_8));
        var decoded = IcebergCdcWorkerWriteReceipt.decode(receipt.encode());
        decoded.requireAllocation(allocation);
        decoded.requireSource(source, output.toByteArray());
        assertThat(decoded.outputs()).containsExactlyElementsOf(outputs);
        assertThat(decoded.task()).isEqualTo(request);
        assertThat(decoded.encode()).containsExactly(receipt.encode());
        var empty = IcebergCdcWorkerWriteReceipt.issued(request, allocation, List.of(),
                "{\"operation\":\"CDC_MERGE\",\"dataFiles\":[],\"deleteFiles\":[]}".getBytes(StandardCharsets.UTF_8));
        var reopened = IcebergCdcWorkerWriteReceipt.decode(empty.encode());
        reopened.requireAllocation(allocation);
        reopened.requireSource(source, output.toByteArray());
        assertThat(reopened.outputs()).isEmpty();
    }
}
