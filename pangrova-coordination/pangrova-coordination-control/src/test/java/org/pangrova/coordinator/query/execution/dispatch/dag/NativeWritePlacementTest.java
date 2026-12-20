package org.pangrova.coordinator.query.execution.dispatch.dag;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.LanceOssOverwriteQualification;
import org.pangrova.protocol.catalog.LanceOssStableMutationQualification;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.config.WriteConfig;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OrdinaryDatasetFileIssuance;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.scheduler.api.enums.HealthState;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeWritePlacementTest {
    @Test
    void originalReplacementRequiresQualifiedProcessOnTheTerminalWriter() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId("catalog-a").setCatalogRevision(2).setConnectorProvider("lance")
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        var worker = new WorkerExecutionIdentity("11111111-1111-4111-8111-111111111111",
                "22222222-2222-4222-8222-222222222222");
        var next = new WorkerExecutionIdentity(worker.admissionDomainId(),
                "33333333-3333-4333-8333-333333333333");
        var inventory = TestWorkerInfoBuilder.canonicalInventory();
        String membership = "f".repeat(64);
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-a", 2), "tenant-a",
                "table", 1, "oss://lake-store/warehouse/table", 3, "_pangrova/prepared/" + membership + ".manifest",
                new byte[32], new byte[32], 4, "V2", membership, 2, "7".repeat(64));
        var binding = LanceWriteBinding.newBuilder().setCatalog(catalog).setDatasetUri(source.datasetUri())
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE)
                .setOrdinaryFile(OrdinaryDatasetFileIssuance.getDefaultInstance())
                .setExpectedReadVersion(source.version()).setBaseSnapshot(SourceSnapshotCodec.encode(source, catalog));
        var placement = new NativeWritePlacement();
        assertThat(placement.forTask(config("INSERT", binding), "tenant-a", List.of())).isEmpty();
        assertThat(placement.forTask(config("OVERWRITE", binding.clone().setDatasetUri("s3://lake-store/table")),
                "tenant-a", List.of())).isEmpty();
        assertThatThrownBy(() -> placement.forTask(config("OVERWRITE", binding), "tenant-a", List.of()))
                .isInstanceOf(IllegalStateException.class);
        placement.installOssOverwrite(new LanceOssOverwriteQualification(
                Set.of(LanceOssOverwriteQualification.cohort(source, catalog, "writer", worker)),
                Sha256Digests.sha256Hex(inventory.toByteArray())));
        var selector = placement.forTask(config("OVERWRITE", binding), "tenant-a", List.of()).orElseThrow();
        assertThat(selector.test(worker("writer", worker, inventory))).isTrue();
        assertThat(selector.test(worker("writer", next, inventory))).isFalse();
        assertThat(selector.test(worker("other", worker, inventory))).isFalse();
        assertThatThrownBy(() -> placement.forTask(config("OVERWRITE", binding), "tenant-b", List.of()))
                .isInstanceOf(IllegalArgumentException.class);

        var update = LanceWriteOperation.LANCE_WRITE_OPERATION_UPDATE;
        var accepted = binding.getBaseSnapshot();
        binding.setSchemaProfile(LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_STANDARD)
                .setSchemaFenceSha256(accepted.getPhysicalSchemaSha256()).setOperation(update);
        var receipt = new org.pangrova.common.file.ExactObjectRevision(org.pangrova.common.enums.StorageType.OSS,
                source.exactRevisionScopeSha256(), "warehouse/table/" + source.manifestRelativePath(),
                "exact-original-version", source.manifestSize());
        binding.getOrdinaryFileBuilder().getBaseManifestBuilder().setRelativePath(source.manifestRelativePath())
                .setContentSha256(accepted.getManifestSha256())
                .setRevision(org.pangrova.protocol.storage.ObjectRevisionCodec.encode(receipt));
        assertThatThrownBy(() -> placement.forTask(config("UPDATE", binding), "tenant-a", List.of()))
                .isInstanceOf(IllegalStateException.class);
        placement.installOssStableMutation(new LanceOssStableMutationQualification(
                Set.of(LanceOssStableMutationQualification.cohort(source, catalog, update, "writer", worker)),
                Sha256Digests.sha256Hex(inventory.toByteArray())));
        var mutation = placement.forTask(config("UPDATE", binding), "tenant-a", List.of()).orElseThrow();
        assertThat(mutation.test(worker("writer", worker, inventory))).isTrue();
        assertThat(mutation.test(worker("writer", next, inventory))).isFalse();
        var merge = binding.clone().setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_MERGE);
        assertThat(placement.forTask(config("MERGE", merge), "tenant-a", List.of()).orElseThrow()
                .test(worker("writer", worker, inventory))).isFalse();
        binding.getOrdinaryFileBuilder().getBaseManifestBuilder().clearRevision();
        assertThatThrownBy(() -> placement.forTask(config("UPDATE", binding), "tenant-a", List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void stableMutationUsesOrdinaryPlacementOnlyForTheExactS3Parent() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId("catalog-a").setCatalogRevision(2).setConnectorProvider("lance")
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        String membership = "f".repeat(64);
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-a", 2), "tenant-a",
                "table", 1, "s3://lake-store/warehouse/table", 3, "_pangrova/prepared/" + membership + ".manifest",
                new byte[32], new byte[32], 4, "V2", membership, 2, "7".repeat(64));
        var accepted = SourceSnapshotCodec.encode(source, catalog);
        var binding = LanceWriteBinding.newBuilder().setCatalog(catalog).setDatasetUri(source.datasetUri())
                .setSchemaProfile(LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_STANDARD)
                .setSchemaFenceSha256(accepted.getPhysicalSchemaSha256())
                .setOrdinaryFile(OrdinaryDatasetFileIssuance.newBuilder().setBaseManifest(
                        LanceReadObjectReceipt.newBuilder().setRelativePath(source.manifestRelativePath())
                                .setContentSha256(accepted.getManifestSha256())))
                .setExpectedReadVersion(source.version()).setBaseSnapshot(accepted);
        var placement = new NativeWritePlacement();
        for (var mode : List.of("UPDATE", "MERGE")) {
            binding.setOperation(LanceWriteOperation.valueOf("LANCE_WRITE_OPERATION_" + mode));
            assertThat(placement.forTask(config(mode, binding), "tenant-a", List.of())).isEmpty();
            assertThatThrownBy(() -> placement.forTask(config(mode, binding), "tenant-b", List.of()))
                    .isInstanceOf(IllegalArgumentException.class);
            for (var invalid : List.of(binding.clone().clearOrdinaryFile(), binding.clone().clearBaseSnapshot(),
                    binding.clone().setExpectedReadVersion(4), binding.clone().clearSchemaFenceSha256(),
                    binding.clone().setDatasetUri("oss://lake-store/warehouse/table"),
                    binding.clone().setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND))) {
                assertThatThrownBy(() -> placement.forTask(config(mode, invalid), "tenant-a", List.of()))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
        assertThat(placement.forTask(new WriteConfig("lake.s.t", "MERGE", List.of(), "PARQUET", 0, null),
                "tenant-a", List.of())).isEmpty();
    }

    private static WriteConfig config(String mode, LanceWriteBinding.Builder binding) {
        String encoded = Base64.getEncoder().encodeToString(
                WriteOutputBinding.newBuilder().setLance(binding).build().toByteArray());
        return new WriteConfig("lake.s.t", mode, List.of(), "LANCE", 0, encoded);
    }

    private static WorkerInfo worker(String id, WorkerExecutionIdentity identity, CapabilityInventory inventory) {
        return new WorkerInfo(id, "127.0.0.1", 8080, 8081, 8082, HealthState.ACTIVE, MemoryPressure.NONE,
                0, 0, 1024, Instant.EPOCH, 1, "default", 2, "rack", List.of(), null, inventory, 0, identity);
    }
}
