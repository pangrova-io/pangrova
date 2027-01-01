package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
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
    void opaqueOriginalReceiptRetainsBytesAndRequiresItsOriginalOperation() throws IOException {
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
        var receipt = IcebergWorkerWriteReceipt.issued(allocation, object, append, IcebergPublicationOperation.APPEND);
        var original = IcebergWorkerWriteReceipt.decode(receipt.encode());
        original.requireOperation(IcebergPublicationOperation.APPEND);
        original.requireAllocation(allocation);
        assertThat(original.encode()).containsExactly(receipt.encode());

        var plan = new CatalogWriteObjectReservation.Plan(allocation.executionId(), "f".repeat(64),
                allocation.deployment(), allocation.tenant(), allocation.schema(), allocation.table(),
                UUID.fromString("00000000-0000-0000-0000-000000000005"), allocation.tableUuid(),
                allocation.baseSnapshot(), allocation.provider(), scope);
        var elected = IcebergAppendWinner.receipts(plan, allocation.outputHandleSha256(), java.util.List.of(original.encode()));
        var admitted = object.toMembershipReceipt(scope);
        IcebergAppendWinner.requireOriginals(elected, java.util.Map.of(admitted.uri(), admitted));
        var sibling = new CatalogObjectMembership.Receipt(admitted.namespaceId(), admitted.uri(), "sibling",
                admitted.bytes(), admitted.sha256());
        assertThatThrownBy(() -> IcebergAppendWinner.requireOriginals(elected, java.util.Map.of(sibling.uri(), sibling)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IcebergAppendWinner.receipts(plan, allocation.outputHandleSha256(),
                java.util.List.of(original.encode(), IcebergEmptyAppendReceipt.issued(allocation).encode())))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] expectedAppend = expectedReceipt(seal, append);
        assertThat(original.encode()).containsExactly(expectedAppend);
        assertThat(Sha256Digests.sha256Hex(original.encode())).isEqualTo(Sha256Digests.sha256Hex(expectedAppend));
        assertThatThrownBy(() -> original.requireOperation(IcebergPublicationOperation.WHOLE_TABLE_OVERWRITE))
                .hasMessageContaining("original write operation");
        var replacement = IcebergWorkerWriteReceipt.issued(allocation, object, overwrite, IcebergPublicationOperation.WHOLE_TABLE_OVERWRITE);
        var restored = IcebergWorkerWriteReceipt.decode(replacement.encode());
        restored.requireOperation(IcebergPublicationOperation.WHOLE_TABLE_OVERWRITE);
        restored.requireAllocation(allocation);
        assertThat(restored.encode()).containsExactly(replacement.encode());
        byte[] expectedOverwrite = expectedReceipt(seal, overwrite);
        assertThat(restored.encode()).containsExactly(expectedOverwrite);
        assertThat(Sha256Digests.sha256Hex(restored.encode())).isEqualTo(Sha256Digests.sha256Hex(expectedOverwrite));
        assertThatThrownBy(() -> restored.requireOperation(IcebergPublicationOperation.APPEND)).hasMessageContaining("original write operation");
        assertThatThrownBy(() -> IcebergWorkerWriteReceipt.issued(allocation, object, overwrite, IcebergPublicationOperation.APPEND))
                .hasMessageContaining("original write operation");
    }

    // Independent PIR1 byte-layout oracle: the current descriptor is part of the issued seal,
    // but changing that identity must not silently change the receipt format or allocation domain.
    private static byte[] expectedReceipt(TaskAdmissionSealRequest seal, byte[] fragment) throws IOException {
        byte[] canonicalSeal = seal.toByteArray();
        var hex = HexFormat.of();
        String root = "oss://fixture-bucket/warehouse/db/docs";
        String generation = hex.formatHex(seal.getCanonicalRequestChecksum().getDigest().toByteArray());
        String uri = root + "/data/attempt-" + generation + ".parquet";
        var allocation = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(allocation)) {
            text(out, "pangrova-iceberg-issued-append-v1");
            field(out, canonicalSeal);
            text(out, "lake");
            text(out, "00000000-0000-0000-0000-000000000003");
            out.writeLong(1);
            text(out, "tenant");
            text(out, "db");
            text(out, "docs");
            text(out, "00000000-0000-0000-0000-000000000004");
            out.writeLong(42);
            text(out, "OSS");
            text(out, "a".repeat(64));
            text(out, root);
            text(out, "b".repeat(64));
            text(out, uri);
        }
        var revision = ExactObjectRevisionRef.newBuilder().setProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                .setScopeSha256(ByteString.copyFrom(hex.parseHex("a".repeat(64))))
                .setObjectKey(URI.create(uri).getRawPath().substring(1)).setVersionId("v1").setSizeBytes(4).build();
        var envelope = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(envelope)) {
            out.writeInt(0x50495231);
            field(out, canonicalSeal);
            out.write(Sha256Digests.sha256().digest(allocation.toByteArray()));
            text(out, uri);
            field(out, revision.toByteArray());
            out.write(hex.parseHex("c".repeat(64)));
            field(out, fragment);
        }
        return envelope.toByteArray();
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        field(out, value.getBytes(StandardCharsets.UTF_8));
    }

    private static void field(DataOutputStream out, byte[] value) throws IOException {
        out.writeInt(value.length);
        out.write(value);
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
