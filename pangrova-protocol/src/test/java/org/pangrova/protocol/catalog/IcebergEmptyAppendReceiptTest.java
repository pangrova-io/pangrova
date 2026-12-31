package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.util.List;
import java.util.Locale;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergEmptyAppendReceiptTest {
    @Test
    void preservesTheExactOriginalZeroRowAllocationForBothProvidersAndBaseKinds() {
        for (StorageType provider : List.of(StorageType.S3, StorageType.OSS)) {
            for (long base : new long[] {-1, 42}) {
                var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_WRITE,
                        new byte[] {1}).build();
                var attempt = request.getAttempt().toBuilder().setWorkerExecutionIdentity(
                        WorkerExecutionIdentity.newBuilder().setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                                .setIncarnationId("00000000-0000-0000-0000-000000000002"));
                var seal = TaskAdmissionSealRequest.newBuilder().setProtocol(request.getProtocol()).setAttempt(attempt)
                        .setDeadlineEpochMs(1770000000000L)
                        .setCanonicalRequestChecksum(ProtocolChecksums.sha256(new byte[] {1, 2, 3})).build();
                var scope = new CatalogObjectMembership.Scope("a".repeat(64),
                        provider.name().toLowerCase(Locale.ROOT) + "://fixture-bucket/warehouse/db/docs");
                var deployment = new SourceCatalogDeployment("lake", "00000000-0000-0000-0000-000000000003", 1);
                var table = UUID.fromString("00000000-0000-0000-0000-000000000004");
                var allocation = new IcebergIssuedWrite(seal, deployment, "tenant", "db", "docs", table,
                        base, provider, scope, "b".repeat(64));
                var plan = new CatalogWriteObjectReservation.Plan(allocation.executionId(), "c".repeat(64), deployment,
                        "tenant", "db", "docs", UUID.fromString("00000000-0000-0000-0000-000000000005"), table,
                        base, provider, scope);
                byte[] encoded = IcebergEmptyAppendReceipt.issued(allocation).encode();
                var reopened = IcebergEmptyAppendReceipt.decode(encoded);
                reopened.requireOperation(IcebergPublicationOperation.APPEND);
                reopened.requireAllocation(allocation);
                assertThat(IcebergAppendWinner.receipts(plan, allocation.outputHandleSha256(), List.of(encoded))).isEmpty();
                assertThatThrownBy(() -> IcebergAppendWinner.receipts(plan, allocation.outputHandleSha256(),
                        List.of(encoded, encoded))).isInstanceOf(IllegalArgumentException.class);
                assertThat(IcebergEmptyAppendReceipt.isEnvelope(encoded)).isTrue();
                assertThat(reopened.seal()).isEqualTo(seal);
                assertThat(reopened.restoreAllocation(plan, allocation.outputHandleSha256())).isEqualTo(allocation);
                assertThat(reopened.encode()).containsExactly(encoded);
            }
        }
    }
}
