package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.WriteOutputBinding;
import java.util.Optional;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.net.URI;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonIssuedWriteTest {
    private static TaskAdmissionSealRequest seal() {
        var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_WRITE,
                new byte[]{1}).build();
        var attempt = request.getAttempt().toBuilder().setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                .setIncarnationId("00000000-0000-0000-0000-000000000002"));
        return TaskAdmissionSealRequest.newBuilder().setProtocol(request.getProtocol()).setAttempt(attempt)
                .setDeadlineEpochMs(1770000000000L)
                .setCanonicalRequestChecksum(ProtocolChecksums.sha256(new byte[]{1, 2, 3})).build();
    }

    private static PaimonRetainedPublication.Root root() {
        return new PaimonRetainedPublication.Root(
                new SourceCatalogDeployment("lake", "00000000-0000-0000-0000-000000000003", 1), "tenant",
                UUID.fromString("00000000-0000-0000-0000-000000000004"), "main", "db", "docs",
                new CatalogObjectMembership.Scope("a".repeat(64), "oss://fixture-bucket/wh/docs"),
                0, "b".repeat(64));
    }

    @Test
    void exactOriginalReceiptRestoresSameParentAndIndependentDomain() {
        var seal = seal();
        var root = root();
        UUID parent = UUID.fromString("00000000-0000-0000-0000-000000000005");
        var issued = new PaimonIssuedWrite(seal, root, parent, 42, "c".repeat(64),
                "data-pg-00000000-0000-0000-0000-000000000006-");
        var plan = new PaimonStagedObject.Plan(root, parent, 42, "d".repeat(64));
        var object = new CatalogObjectMembership.ExactReceipt(issued.uri(),
                new ExactObjectRevision(StorageType.OSS, root.scope().namespaceId(),
                        URI.create(issued.uri()).getRawPath().substring(1), "v1", 4), "e".repeat(64));
        byte[] message = {1, 2, 3, 4};
        var envelope = PaimonWorkerWriteReceipt.issued(issued, object, message);
        var wire = envelope.encode();
        assertThat(PaimonWorkerWriteReceipt.isEnvelope(wire)).isTrue();
        assertThat(IcebergWorkerWriteReceipt.isEnvelope(wire)).isFalse();
        var restored = PaimonWorkerWriteReceipt.decode(wire);
        assertThat(restored.encode()).containsExactly(wire);
        assertThat(restored.restoreAllocation(plan, issued.outputHandleSha256())).isEqualTo(issued);
        assertThat(restored.sdkFragment()).containsExactly(message);
        message[0] = 9;
        assertThat(restored.sdkFragment()).containsExactly(new byte[]{1, 2, 3, 4});
        var newer = new PaimonStagedObject.Plan(root, UUID.randomUUID(), 43, plan.fingerprint());
        assertThatThrownBy(() -> restored.restoreAllocation(newer, issued.outputHandleSha256()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IcebergWorkerWriteReceipt.decode(wire)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void electedAppendRejectsAnotherSdkMessageEvenWithTheSameAllocation() {
        var root = root();
        var parent = UUID.randomUUID();
        var output = binding("first");
        var issued = new PaimonIssuedWrite(seal(), root, parent, -1,
                OriginalSdkWriteIssuance.originalOutputHandleSha256(output),
                "data-pg-00000000-0000-0000-0000-000000000006-");
        var plan = new PaimonStagedObject.Plan(root, parent, 0, "d".repeat(64));
        var object = new CatalogObjectMembership.ExactReceipt(issued.uri(),
                new ExactObjectRevision(StorageType.OSS, root.scope().namespaceId(),
                        URI.create(issued.uri()).getRawPath().substring(1), "v1", 4), "e".repeat(64));
        var schema = new PaimonInitialSchema(root.schemaFingerprint(), root.scope().tableRoot() + "/schema/schema-0",
                "{}", Sha256Digests.sha256Hex(new byte[]{123, 125}));
        var selected = new PaimonAppendSelection(root, parent, 0, schema, Optional.empty());
        var admission = new OriginalSdkWriteAdmission.Paimon(issued, selected);
        var first = PaimonWorkerWriteReceipt.issued(issued, object, new byte[]{1}).encode();
        var changed = PaimonWorkerWriteReceipt.issued(issued, object, new byte[]{2}).encode();
        var winner = PaimonAppendWinner.elected(admission, first);
        winner.requireSame(PaimonAppendWinner.elected(admission, first.clone()));
        assertThat(winner.requireJournal(plan, output, schema.sha256(), first)).isEqualTo(issued);
        assertThatThrownBy(() -> winner.requireSame(PaimonAppendWinner.elected(admission, changed)))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> winner.requireJournal(plan, output, schema.sha256(), changed))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> winner.requireJournal(plan, binding("another"), schema.sha256(), first))
                .isInstanceOf(IllegalArgumentException.class);

        var fixed = new PaimonFixedIssuedOutputs(issued, schema.sha256(), 2, 2);
        var empty = PaimonEmptyAppendReceipt.issued(fixed).encode();
        var fixedWinner = PaimonAppendWinner.elected(new OriginalSdkWriteAdmission.PaimonFixed(fixed, selected), empty);
        assertThat(fixedWinner.requireJournal(plan, output, schema.sha256(), empty)).isEqualTo(fixed);
        assertThatThrownBy(() -> fixedWinner.requireJournal(plan, output, "a".repeat(64), empty))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> winner.requireSame(fixedWinner)).isInstanceOf(SecurityException.class);
    }

    private static byte[] binding(String value) {
        var payload = ByteString.copyFromUtf8(value);
        var handle = SerializedConnectorOutputHandle.newBuilder().setPayload(payload)
                .setPayloadChecksum(ProtocolChecksums.sha256(payload));
        return WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                .setOutputHandle(handle)).build().toByteArray();
    }
}
