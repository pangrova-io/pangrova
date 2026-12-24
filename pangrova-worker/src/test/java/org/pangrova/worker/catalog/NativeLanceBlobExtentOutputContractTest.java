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

    @Test
    void typedWorkerOutputAcceptsOneExactOriginalHeldS3FileOnly() {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(3)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var digest = ProtocolChecksums.sha256(new byte[]{2});
        var schemaFence = digest.getDigest().toByteArray();
        String intent = "ab".repeat(32);
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "files", 1, "s3://bucket/db/files", 1, "_pangrova/prepared/" + intent + ".manifest",
                schemaFence, schemaFence, 10, "V2", intent, 3, "cd".repeat(32));
        var destination = new AcceptedSourceSnapshot(source.deployment(), "tenant", "table", 1,
                "s3://bucket/db/t", 1, "_pangrova/prepared/" + "ef".repeat(32) + ".manifest",
                schemaFence, schemaFence, 10, "V2", "ef".repeat(32), 3, "cd".repeat(32));
        var allocation = new NativeWriteAllocation(destination.datasetUri(), NativeWriteOperation.APPEND,
                destination.version(), schemaFence, "write", "_pangrova/write-staging/write", "generation",
                List.of("payload"));
        var file = originalFile(source, catalog);
        var schema = new org.apache.arrow.vector.types.pojo.Schema(List.of(
                new org.apache.arrow.vector.types.pojo.Field("payload",
                        new org.apache.arrow.vector.types.pojo.FieldType(true,
                                new org.apache.arrow.vector.types.pojo.ArrowType.Struct(), null,
                                java.util.Map.of("ARROW:extension:name", "lance.blob.v2")),
                        List.of(new org.apache.arrow.vector.types.pojo.Field("data",
                                        org.apache.arrow.vector.types.pojo.FieldType.nullable(
                                                new org.apache.arrow.vector.types.pojo.ArrowType.LargeBinary()), List.of()),
                                new org.apache.arrow.vector.types.pojo.Field("uri",
                                        org.apache.arrow.vector.types.pojo.FieldType.nullable(
                                                new org.apache.arrow.vector.types.pojo.ArrowType.Utf8()), List.of())))));
        var input = org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.encode(
                org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.freeze(
                        allocation, schema, 1, 4096, 8192, 1));
        var wire = LanceWriteBinding.newBuilder().setCatalog(catalog).setDatasetUri(destination.datasetUri())
                .setExpectedReadVersion(1).setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setWriteId(allocation.writeId()).setGeneration(allocation.generation())
                .setAllocationStagingPrefix(allocation.stagingPrefix()).addAllWriteColumnNames(allocation.writeColumnNames())
                .setSchemaFenceSha256(digest).setBaseSnapshot(SourceSnapshotCodec.encodeExtent(destination, catalog))
                .setOriginalInputAllocation(input).build();
        var entered = org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.attachRetainedFile(
                org.pangrova.protocol.v2.WriteOutputBinding.newBuilder().setLance(wire).build(), file).getLance();
        var typed = handle(destination, allocation, true);
        NativeOutputAllocationValidation.validateLanceAllocation(entered, typed);
        var invalid = entered.toBuilder().setOriginalInputAllocation(entered.getOriginalInputAllocation().toBuilder()
                .setMaximumRows(2)).build();
        assertThatThrownBy(() -> NativeOutputAllocationValidation.validateLanceAllocation(invalid, typed))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static org.pangrova.protocol.catalog.OriginalRetainedFile originalFile(AcceptedSourceSnapshot source,
            CatalogExecutionBinding catalog) {
        var now = java.time.Instant.EPOCH;
        var owner = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                "execution", "owner", "incarnation", 1, now, now.plusSeconds(5));
        var key = new org.pangrova.connector.api.metadata.SourceTableKey("tenant",
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "files"));
        var publication = java.util.UUID.fromString("11111111-1111-1111-1111-111111111111");
        var sha = Sha256Digests.sha256Hex("retained bytes");
        String locator = "pangrova-blob://exact/" + Sha256Digests.sha256Hex("tenant") + "/" + publication
                + "/22222222-2222-2222-2222-222222222222/" + "e".repeat(64) + "/" + sha;
        var row = new org.pangrova.protocol.catalog.StageFileSnapshotAuthority.Selection(key, source, owner,
                "content", publication, Sha256Digests.sha256Hex(locator), sha, 24, "image/png");
        var revision = new org.pangrova.common.file.ExactObjectRevision(
                org.pangrova.common.enums.StorageType.S3, "cd".repeat(32), "files/original", "immutable", row.bytes());
        return new org.pangrova.protocol.catalog.StageFileSnapshotAuthority.Publication(key, source, owner,
                "content", publication, catalog, "payload").freeze(row, revision, locator);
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
