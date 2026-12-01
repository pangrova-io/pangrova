package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.catalog.IcebergCatalogPublication.Operation;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.WriteOutputBinding;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergIssuedWriteTest {
    @Test
    void opaqueOriginalReceiptRetainsBytesAndRequiresItsOriginalOperation() {
        var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_WRITE,
                new byte[]{1}).build();
        var attempt = request.getAttempt().toBuilder().setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                .setIncarnationId("00000000-0000-0000-0000-000000000002"));
        var seal = TaskAdmissionSealRequest.newBuilder().setProtocol(request.getProtocol()).setAttempt(attempt)
                .setDeadlineEpochMs(1770000000000L)
                .setCanonicalRequestChecksum(ProtocolChecksums.sha256(new byte[]{1, 2, 3})).build();
        var scope = new CatalogObjectMembership.Scope("a".repeat(64), "oss://fixture-bucket/warehouse/db/docs");
        var allocation = new IcebergIssuedWrite(seal,
                new SourceCatalogDeployment("lake", "00000000-0000-0000-0000-000000000003", 1),
                "tenant", "db", "docs", UUID.fromString("00000000-0000-0000-0000-000000000004"), 42,
                StorageType.OSS, scope, "b".repeat(64));
        var revision = new ExactObjectRevision(StorageType.OSS, scope.namespaceId(),
                URI.create(allocation.uri()).getRawPath().substring(1), "v1", 4);
        var object = new CatalogObjectMembership.ExactReceipt(allocation.uri(), revision, "c".repeat(64));
        byte[] append = "[{}]".getBytes(StandardCharsets.UTF_8);
        byte[] overwrite = "{\"operation\":\"OVERWRITE\"}".getBytes(StandardCharsets.UTF_8);
        var receipt = IcebergWorkerWriteReceipt.issued(allocation, object, append, Operation.APPEND);
        var original = IcebergWorkerWriteReceipt.decode(receipt.encode());
        original.requireOperation(Operation.APPEND);
        original.requireAllocation(allocation);
        assertThat(original.encode()).containsExactly(receipt.encode());
        assertThat(Sha256Digests.sha256Hex(original.encode()))
                .isEqualTo("076ebede74f6a69a6a3cf4d30a5d616f557752d028dc254683163a8c44689877");
        assertThatThrownBy(() -> original.requireOperation(Operation.WHOLE_TABLE_OVERWRITE))
                .hasMessageContaining("original write operation");
        var replacement = IcebergWorkerWriteReceipt.issued(allocation, object, overwrite, Operation.WHOLE_TABLE_OVERWRITE);
        var restored = IcebergWorkerWriteReceipt.decode(replacement.encode());
        restored.requireOperation(Operation.WHOLE_TABLE_OVERWRITE);
        restored.requireAllocation(allocation);
        assertThat(restored.encode()).containsExactly(replacement.encode());
        assertThat(Sha256Digests.sha256Hex(restored.encode()))
                .isEqualTo("e11aed44580b8b40750973d4157835b7befd9724669d279c45dddc5d739ae274");
        assertThatThrownBy(() -> restored.requireOperation(Operation.APPEND)).hasMessageContaining("original write operation");
        assertThatThrownBy(() -> IcebergWorkerWriteReceipt.issued(allocation, object, overwrite, Operation.APPEND))
                .hasMessageContaining("original write operation");
    }

    @Test
    void originalHandleDigestUsesTheExistingSerializedPayloadWithoutChangingItsRepresentation() {
        var payload = ByteString.copyFromUtf8("original immutable connector handle");
        var output = SerializedConnectorOutputHandle.newBuilder().setPayload(payload)
                .setPayloadChecksum(ProtocolChecksums.sha256(payload));
        byte[] encoded = WriteOutputBinding.newBuilder()
                .setConnector(ConnectorWriteBinding.newBuilder().setOutputHandle(output)).build().toByteArray();

        assertThat(IcebergIssuedWrite.originalOutputHandleSha256(encoded))
                .isEqualTo(Sha256Digests.sha256Hex(payload.toByteArray()));
    }

    @Test
    void originalHandleCannotBeResolvedFromWrongKindMissingChecksumOrMalformedBytes() {
        var absent = WriteOutputBinding.getDefaultInstance().toByteArray();
        var missing = WriteOutputBinding.newBuilder()
                .setConnector(ConnectorWriteBinding.getDefaultInstance()).build().toByteArray();
        for (byte[] encoded : new byte[][] {absent, missing}) {
            assertThatThrownBy(() -> IcebergIssuedWrite.originalOutputHandleSha256(encoded))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("handle unavailable");
        }
        var output = SerializedConnectorOutputHandle.newBuilder().setPayload(ByteString.copyFromUtf8("handle"));
        byte[] incomplete = WriteOutputBinding.newBuilder()
                .setConnector(ConnectorWriteBinding.newBuilder().setOutputHandle(output)).build().toByteArray();
        assertThatThrownBy(() -> IcebergIssuedWrite.originalOutputHandleSha256(incomplete))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("digest differs");
        assertThatThrownBy(() -> IcebergIssuedWrite.originalOutputHandleSha256(new byte[] {(byte) 0x80}))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Malformed");
    }
}
