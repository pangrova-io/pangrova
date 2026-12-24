package org.pangrova.coordinator.metadata;

import org.pangrova.protocol.write.LanceWriteOperationCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;

import com.google.protobuf.ByteString;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.NativePhysicalWriteAllocation;
import org.pangrova.protocol.write.PhysicalFileWriteBindingFactory;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;

/** Builds the immutable connector write contract dispatched to Workers. */
public final class ConnectorWriteBindingFactory {

    private ConnectorWriteBindingFactory() {}

    /** Builds the exact output binding for a connector write. */
    public static WriteOutputBinding create(
            CatalogHandle catalogHandle,
            ConnectorOutputTableHandle outputHandle) {
        if (!(catalogHandle instanceof ConnectorCatalogHandle connectorCatalog)) {
            throw new IllegalArgumentException(
                    "Distributed connector write requires a connector catalog");
        }
        CatalogDescriptor descriptor = connectorCatalog.getDescriptor();
        var serialized = serialize(connectorCatalog.getOutputHandleCodec(), outputHandle);
        var allocation = outputHandle.nativeWriteAllocation();
        var physical = outputHandle.nativePhysicalWriteAllocation();
        var originalInput = outputHandle.nativeOriginalArrowInputAllocation();
        var ordinaryFile = outputHandle.nativeDatasetFileLimits();
        if (ordinaryFile.isPresent() && (allocation.isEmpty() || originalInput.isPresent())) {
            throw new IllegalArgumentException("Ordinary file requires its own Dataset allocation");
        }
        if (outputHandle.acceptedWriteBaseExtent() && originalInput.isEmpty()) {
            throw new IllegalArgumentException("Typed extent base requires the original eager input allocation");
        }
        if (originalInput.isPresent() && allocation.isEmpty()) {
            throw new IllegalArgumentException("Original Arrow input requires its exact Dataset allocation");
        }
        if (allocation.isPresent() && physical.isPresent()) {
            throw new IllegalArgumentException("One output handle cannot own both Dataset and physical sinks");
        }
        if (physical.isPresent()) {
            return physical(catalogBinding(descriptor), serialized, physical.orElseThrow());
        }
        if (allocation.isPresent()) {
            var output = lance(catalogBinding(descriptor), serialized, allocation.orElseThrow(),
                    outputHandle.acceptedWriteBaseSnapshot(), outputHandle.nativeDatasetSchemaProfile(),
                    outputHandle.acceptedWriteBaseExtent());
            if (originalInput.isPresent()) {
                return output.toBuilder().setLance(output.getLance().toBuilder().setOriginalInputAllocation(
                        OriginalArrowInputAllocationCodec.encode(originalInput.orElseThrow()))).build();
            }
            if (ordinaryFile.isPresent()) {
                return output.toBuilder().setLance(output.getLance().toBuilder().setOrdinaryFile(
                        LanceOrdinaryFilePlan.template(ordinaryFile.orElseThrow(), output.getLance(),
                                outputHandle.nativeDatasetFileBaseRevision())).addAllOrdinaryFileVectors(
                                org.pangrova.protocol.write.OrdinaryDatasetVectorColumns.encode(outputHandle))).build();
            }
            return output;
        }
        return WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                .setCatalog(catalogBinding(descriptor)).setOutputHandle(serialized)).build();
    }

    private static SerializedConnectorOutputHandle serialize(
            ConnectorOutputHandleCodec codec, ConnectorOutputTableHandle outputHandle) {
        byte[] payload = codec.serialize(outputHandle);
        return SerializedConnectorOutputHandle.newBuilder()
                .setTypeUrl(codec.typeUrl())
                .setCodecVersion(codec.codecVersion())
                .setPayload(ByteString.copyFrom(payload))
                .setPayloadChecksum(checksum(payload))
                .addAllWriteColumnNames(codec.writeColumnNames(outputHandle)).build();
    }

    private static WriteOutputBinding lance(CatalogExecutionBinding catalog,
            SerializedConnectorOutputHandle serialized, NativeWriteAllocation nativeOutput,
            java.util.Optional<org.pangrova.connector.api.metadata.AcceptedSourceSnapshot> baseSnapshot,
            org.pangrova.connector.api.enums.NativeDatasetSchemaProfile profile, boolean extent) {
        if (!nativeOutput.writeColumnNames().equals(serialized.getWriteColumnNamesList())) {
            throw new IllegalArgumentException("Native allocation columns differ from connector handle");
        }
        if ((nativeOutput.readVersion() == 0) != baseSnapshot.isEmpty()) {
            throw new IllegalArgumentException("Dataset write allocation lacks its exact accepted base");
        }
        baseSnapshot.ifPresent(base -> {
            if (!base.datasetUri().equals(nativeOutput.datasetUri())
                    || base.version() != nativeOutput.readVersion()
                    || !java.security.MessageDigest.isEqual(
                            base.schemaSha256(), nativeOutput.schemaFenceSha256())) {
                throw new IllegalArgumentException("Dataset write allocation differs from its accepted base");
            }
        });
        LanceWriteOperation operation = LanceWriteOperationCodec.encode(nativeOutput.operation());
        if (extent && (baseSnapshot.isEmpty() || operation != LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)) {
            throw new IllegalArgumentException("Typed extent source requires its original positive APPEND");
        }
        if (profile == org.pangrova.connector.api.enums.NativeDatasetSchemaProfile.REALTIME_EVENT
                && operation != LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE) {
            throw new IllegalArgumentException("Realtime event schema is reserved for the original empty CREATE");
        }
        var binding = LanceWriteBinding.newBuilder()
                .setSchemaProfile(org.pangrova.protocol.write.NativeDatasetSchemaProfiles.encode(profile))
                .setCatalog(catalog).setOutputHandle(serialized)
                .setDatasetUri(nativeOutput.datasetUri())
                .setOperation(operation)
                .setExpectedReadVersion(nativeOutput.readVersion())
                .setSchemaFenceSha256(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(nativeOutput.schemaFenceSha256())))
                .setWriteId(nativeOutput.writeId()).setGeneration(nativeOutput.generation())
                .setTransactionStagingPrefix(nativeOutput.stagingPrefix())
                .setAllocationStagingPrefix(nativeOutput.stagingPrefix())
                .addAllWriteColumnNames(nativeOutput.writeColumnNames());
        baseSnapshot.ifPresent(base -> binding.setBaseSnapshot(extent
                ? org.pangrova.protocol.source.SourceSnapshotCodec.encodeExtent(base, catalog)
                : org.pangrova.protocol.source.SourceSnapshotCodec.encode(base, catalog)));
        return WriteOutputBinding.newBuilder().setLance(binding).build();
    }

    private static WriteOutputBinding physical(CatalogExecutionBinding catalog,
            SerializedConnectorOutputHandle serialized, NativePhysicalWriteAllocation allocation) {
        var binding = PhysicalFileWriteBindingFactory.template(allocation);
        if (!binding.getColumnsList().stream().map(column -> column.getName()).toList()
                .equals(serialized.getWriteColumnNamesList())) {
            throw new IllegalArgumentException("Physical allocation columns differ from connector handle");
        }
        return WriteOutputBinding.newBuilder().setPhysical(binding.toBuilder()
                .setCatalog(catalog).setOutputHandle(serialized)).build();
    }

    private static CatalogExecutionBinding catalogBinding(CatalogDescriptor descriptor) {
        return CatalogExecutionBindingFactory.from(descriptor);
    }

    private static Checksum checksum(byte[] value) {
        return ProtocolChecksums.sha256(value);
    }
}
