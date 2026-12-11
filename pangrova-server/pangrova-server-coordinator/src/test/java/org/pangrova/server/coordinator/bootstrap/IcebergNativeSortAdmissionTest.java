package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergNativeSortAdmissionTest {
    @Test
    void readsTheIndependentPeerReservationFromTheExistingDeploymentManifest(@TempDir Path directory) throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var tls = ca.issue("coordinator", "localhost", false);
            var listener = new StaticCompactionTransport.Listener("localhost", 8443,
                    tls.certificateChain().toString(), tls.privateKey().toString(), ca.root().toString(), 4, 2, 4, 8000);
            var run = new StaticCompactionTransport.Run(2, 30000,
                    new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096), 60000, 2, 2, 200, 100);
            var scope = new StaticCompactionAdmission.CatalogScope("catalog", UUID.randomUUID().toString(),
                    1, "a".repeat(64), "tenant");
            var credential = Files.writeString(directory.resolve("peer"), UUID.randomUUID().toString());
            var worker = new StaticCompactionAdmission.PeerResources("worker", UUID.randomUUID().toString(),
                    UUID.randomUUID().toString(), credential.toString(), Set.of("tenant"),
                    2, 65536, 32768, 131072, 65536);
            var budget = new NativeSortBudget(1024, 8192, 2048, 8192, 2);
            var sorted = new IcebergCompactionDeploymentFactory.SortPeer(
                    worker.workerId(), worker.admissionDomainId(), worker.incarnationId(), budget);
            var metadata = new IcebergCompactionDeploymentFactory.Metadata(directory.toString(), 1024, 2048, 1024, 1);
            var manifest = new IcebergCompactionDeploymentFactory.Manifest(1, listener, run, metadata,
                    List.of(scope), List.of(worker), List.of(sorted));
            var path = directory.resolve("deployment.json");
            JsonMapperFactory.writer().writeValue(path.toFile(), manifest);
            var deployment = new IcebergCompactionDeploymentFactory().prepare(Map.of("manifest-file", path.toString()),
                    peer -> assertThat(peer).isNotBlank());
            var original = new IcebergCompactionQualification.Peer("worker",
                    new WorkerExecutionIdentity(worker.admissionDomainId(), worker.incarnationId()));
            assertThat(deployment.ordinaryIceberg()).singleElement().satisfies(qualified -> {
                assertThat(qualified.nativeSort()).containsExactlyEntriesOf(Map.of(original, budget));
                assertThat(qualified.deleteAware()).isEmpty();
            });
            var explicit = new IcebergCompactionDeploymentFactory.Manifest(1, listener, run, metadata,
                    List.of(scope), List.of(worker), List.of(), List.of(
                            new IcebergCompactionDeploymentFactory.DeleteAwarePeer(worker.workerId(),
                                    worker.admissionDomainId(), worker.incarnationId(), scope)));
            JsonMapperFactory.writer().writeValue(path.toFile(), explicit);
            var deleteDeployment = new IcebergCompactionDeploymentFactory().prepare(
                    Map.of("manifest-file", path.toString()), peer -> assertThat(peer).isNotBlank());
            assertThat(deleteDeployment.ordinaryIceberg()).singleElement().satisfies(qualified -> {
                assertThat(qualified.deleteAware()).containsExactly(original);
                assertThat(qualified.nativeSort()).isEmpty();
            });
            assertThat(deleteDeployment.preparedRecovery()).isEmpty();
            assertThat(deployment.preparedRecovery()).isEmpty();
        }
    }

    @Test
    void preservesTheOriginalGrantAndAllocatesPreciselyTheFiveProvisionedResources() {
        var original = StageResourceGrant.newBuilder().setCpuSlots(2).setJvmHeapBytes(4096)
                .setSpillBytes(16384).setObjectStoreReadBytes(4096).setObjectStoreWriteBytes(2048).build();
        var provisioned = new NativeSortBudget(1024, 8192, 2048, 8192, 2);
        long available = 4096 + 1024 + 8192;
        var sorted = IcebergCompactionCatalogs.sortedGrant(original, provisioned, available).orElseThrow();
        assertThat(NativeSortBudget.original(sorted)).isEqualTo(provisioned);
        assertThat(sorted.getNativeMemoryBytes()).isEqualTo(9216);
        assertThat(sorted.toBuilder().clearNativeMemoryBytes().clearCompactionNativeSort().build()).isEqualTo(original);
        assertThat(IcebergCompactionCatalogs.sortedGrant(original, null, available)).isEmpty();
        assertThat(IcebergCompactionCatalogs.sortedGrant(original, provisioned, available - 1)).isEmpty();
    }
}
