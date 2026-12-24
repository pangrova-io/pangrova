package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.OriginalArrowRetainedFileInput;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeLanceBlobExtentOutputContractTest {
    @Test
    void actualWorkerRequiresExactConnectorTypedMarkerAndRejectsLegacyOrSpecializedMix() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(3)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var sha = Sha256Digests.sha256().digest(new byte[]{1});
        String intent = "ab".repeat(32);
        var accepted = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 1, "s3://bucket/db/t", 3, "_pangrova/prepared/" + intent + ".manifest",
                sha, sha, 10, "V2", intent, 3, "cd".repeat(32));
        var allocation = new NativeWriteAllocation(accepted.datasetUri(), NativeWriteOperation.APPEND, accepted.version(),
                sha, "write", "_pangrova/write-staging/write", "generation", List.of("id"));
        var wire = LanceWriteBinding.newBuilder().setCatalog(catalog).setDatasetUri(accepted.datasetUri())
                .setExpectedReadVersion(accepted.version()).setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setWriteId(allocation.writeId()).setGeneration(allocation.generation())
                .setAllocationStagingPrefix(allocation.stagingPrefix()).addAllWriteColumnNames(allocation.writeColumnNames())
                .setSchemaFenceSha256(ProtocolChecksums.sha256(new byte[]{1}))
                .setBaseSnapshot(SourceSnapshotCodec.encodeExtent(accepted, catalog))
                .setOriginalInputAllocation(OriginalArrowInputAllocation.getDefaultInstance()).build();
        var typed = handle(accepted, allocation, true);
        var legacy = handle(accepted, allocation, false);
        NativeOutputAllocationValidation.validateLanceAllocation(wire, typed);
        assertThatThrownBy(() -> NativeOutputAllocationValidation.validateLanceAllocation(wire, legacy))
                .isInstanceOf(IllegalArgumentException.class);
        var downgrade = wire.toBuilder().setBaseSnapshot(SourceSnapshotCodec.encode(accepted, catalog)).build();
        NativeOutputAllocationValidation.validateLanceAllocation(downgrade, legacy);
        assertThatThrownBy(() -> NativeOutputAllocationValidation.validateLanceAllocation(downgrade, typed))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeOutputAllocationValidation.validateLanceAllocation(
                wire.toBuilder().clearOriginalInputAllocation().build(), typed))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeOutputAllocationValidation.validateLanceAllocation(wire.toBuilder()
                .setOriginalInputAllocation(OriginalArrowInputAllocation.newBuilder()
                        .setRetainedFile(OriginalArrowRetainedFileInput.getDefaultInstance())).build(), typed))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static ConnectorOutputTableHandle handle(AcceptedSourceSnapshot accepted, NativeWriteAllocation allocation,
            boolean extent) {
        return new ConnectorOutputTableHandle() {
            @Override public boolean acceptedWriteBaseExtent() { return extent; }
            @Override public Optional<AcceptedSourceSnapshot> acceptedWriteBaseSnapshot() { return Optional.of(accepted); }
            @Override public Optional<NativeWriteAllocation> nativeWriteAllocation() { return Optional.of(allocation); }
        };
    }
}
