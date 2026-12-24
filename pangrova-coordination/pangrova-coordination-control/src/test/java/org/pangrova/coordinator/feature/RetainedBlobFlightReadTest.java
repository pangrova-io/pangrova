package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedBlobFlightReadTest {
    private static final String MEMBERSHIP = "a".repeat(64);
    private static final String SCOPE = "b".repeat(64);

    @Test
    void proofUsesTheSameCompleteCatalogBindingAsTheOriginalNativeRead() {
        var original = deployment("warehouse");
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("catalog", "incarnation", 3),
                "tenant", "table-id", 1, "s3://bucket/warehouse", 2,
                "_pangrova/prepared/" + MEMBERSHIP + ".manifest", new byte[32], new byte[32], 192,
                "V2", MEMBERSHIP, 3, SCOPE);
        var binding = CatalogExecutionBindingFactory.from(original);
        var selected = SourceSnapshotCodec.encode(source, binding);

        assertThat(RetainedBlobFlightRead.requireFrozenSource(original, source, selected)).isEqualTo(binding);
        var typed = SourceSnapshotCodec.encodeExtent(source, binding);
        assertThat(RetainedBlobFlightRead.requireFrozenSource(original, source, typed)).isEqualTo(binding);
        assertThatThrownBy(() -> RetainedBlobFlightRead.requireFrozenSource(original, source,
                typed.toBuilder().setVersion(3).build())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> RetainedBlobFlightRead.requireFrozenSource(original, source,
                typed.toBuilder().setClosureProfileValue(99).build())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> RetainedBlobFlightRead.requireFrozenSource(deployment("changed"), source, selected))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> RetainedBlobFlightRead.requireFrozenSource(original, source,
                selected.toBuilder().setCatalog(binding.toBuilder().clearConfigurationFingerprint()).build()))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> RetainedBlobFlightRead.requireFrozenSource(original, source,
                selected.toBuilder().setVersion(3).build())).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void enteredProofKeepsTheAdmittedEvidenceAndWorkerIncarnation() {
        var inventory = org.pangrova.protocol.v2.CapabilityInventory.newBuilder()
                .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current()).build();
        String digest = org.pangrova.common.crypto.Sha256Digests.sha256Hex(inventory.toByteArray());
        var signed = new TrainingDatasetReadService.BlobFlightRole("worker", "a".repeat(64), digest);
        var other = new TrainingDatasetReadService.BlobFlightRole("worker", "b".repeat(64), digest);
        String domain = "00000000-0000-0000-0000-000000000001";
        var incarnation = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                domain, "00000000-0000-0000-0000-000000000002");
        var restart = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                domain, "00000000-0000-0000-0000-000000000003");
        var pending = new RetainedBlobFlightRead(null,
                org.pangrova.protocol.v2.RetainedBlobReadDetail.getDefaultInstance(), signed, incarnation);
        assertThat(pending.supports(signed, "worker", incarnation, inventory)).isTrue();
        assertThat(pending.supports(other, "worker", incarnation, inventory)).isFalse();
        assertThat(pending.supports(signed, "worker", restart, inventory)).isFalse();
    }

    @Test
    void roleIntersectionRejectsReplacementWithoutReadingAPage() {
        var worker = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                "worker", "domain", "incarnation", "a".repeat(64));
        var cursor = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedPartitionCursor() {
            @Override
            public org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker worker() {
                return worker;
            }

            @Override
            public org.pangrova.connector.api.metadata.NativeDatasetScanPage page(java.util.OptionalLong after,
                    int pageSize, org.pangrova.connector.api.metadata.SplitPlanningBudget budget) {
                throw new AssertionError("Joining role evidence must not open a physical page");
            }
        };
        cursor.requireWorker(worker);
        var replaced = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                "worker", "domain", "replacement", "a".repeat(64));
        var differentInventory = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                "worker", "domain", "incarnation", "b".repeat(64));
        assertThatThrownBy(() -> cursor.requireWorker(replaced)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> cursor.requireWorker(differentInventory)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void ossEnrollmentCannotBorrowAnotherRestWorkerOrInventory() {
        var proof = new TrainingDatasetReadService.OssBlobRestRole("worker", "a".repeat(64), "b".repeat(64));
        proof.requireDeclaredWorker(
                new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                        "worker", "domain", "incarnation", "b".repeat(64)));
        assertThatThrownBy(() -> proof.requireDeclaredWorker(
                new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                        "another-worker", "domain", "incarnation", "b".repeat(64))))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> proof.requireDeclaredWorker(
                new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                        "worker", "domain", "incarnation", "c".repeat(64))))
                .isInstanceOf(IllegalStateException.class);
    }

    private static CatalogDescriptor deployment(String warehouse) {
        return new CatalogDescriptor("catalog", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/" + warehouse), "", Set.of("tenant"), "incarnation", 3);
    }
}
