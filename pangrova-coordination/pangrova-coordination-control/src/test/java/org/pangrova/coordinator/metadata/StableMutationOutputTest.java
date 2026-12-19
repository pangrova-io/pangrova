package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StableMutationOutputTest {
    private static final NativeDatasetFileLimits LIMITS = new NativeDatasetFileLimits(65_536, 1024, 4096, 2);

    @Test
    void stableMutationNeverFallsThroughToAnUnboundDatasetPreparation() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId("catalog-a").setCatalogRevision(2).setConnectorProvider("lance")
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        String membership = "f".repeat(64);
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-a", 2), "tenant-a",
                "table", 1, "s3://lake-store/warehouse/table", 3, "_pangrova/prepared/" + membership + ".manifest",
                new byte[32], new byte[32], 4, "V2", membership, 2, "7".repeat(64));
        var revision = new ExactObjectRevision(StorageType.S3, source.exactRevisionScopeSha256(),
                "warehouse/table/" + source.manifestRelativePath(), "v1", source.manifestSize());
        var accepted = SourceSnapshotCodec.encode(source, catalog);
        for (var mode : List.of("UPDATE", "MERGE")) {
            var output = new Output(mode, revision);
            var binding = LanceWriteBinding.newBuilder().setCatalog(catalog).setDatasetUri(source.datasetUri())
                    .setExpectedReadVersion(source.version()).setBaseSnapshot(accepted)
                    .setSchemaProfile(LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_STANDARD)
                    .setSchemaFenceSha256(accepted.getPhysicalSchemaSha256())
                    .setOperation(LanceWriteOperation.valueOf("LANCE_WRITE_OPERATION_" + mode));
            var file = LanceOrdinaryFilePlan.template(LIMITS, binding.build(), Optional.of(revision));
            binding.setOrdinaryFile(file);
            WorkerNativeDatasetControl.requireStableMutationOutput(binding.build(), output);
            for (var invalid : List.of(binding.clone().clearOrdinaryFile(), binding.clone().clearBaseSnapshot(),
                    binding.clone().setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE),
                    binding.clone().setOrdinaryFile(file.toBuilder().setMaximumFiles(3)),
                    binding.clone().setOrdinaryFile(file.toBuilder().clearBaseManifest()))) {
                assertThatThrownBy(() -> WorkerNativeDatasetControl.requireStableMutationOutput(invalid.build(), output))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    private record Output(String writeMode, ExactObjectRevision revision) implements ConnectorOutputTableHandle {
        @Override public Optional<NativeDatasetFileLimits> nativeDatasetFileLimits() {
            return Optional.of(LIMITS);
        }

        @Override public Optional<ExactObjectRevision> nativeDatasetFileBaseRevision() {
            return Optional.of(revision);
        }
    }
}
