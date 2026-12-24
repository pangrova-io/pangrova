package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.util.Objects;
import java.nio.ByteBuffer;

/** Connector-supplied, frozen logical Arrow schema for a private original-input task. */
public final class OriginalArrowInputAllocationCodec {
    private OriginalArrowInputAllocationCodec() {}

    /** Uses the original logical SDK schema, including nested and table metadata; sends no row data. */
    public static NativeOriginalArrowInputAllocation freeze(
            NativeWriteAllocation output, Schema logicalSchema,
            long maximumRows, long maximumObjectBytes, long maximumTotalBytes, int maximumObjects) {
        Objects.requireNonNull(output, "output");
        Objects.requireNonNull(logicalSchema, "logicalSchema");
        if (!logicalSchema.getFields().stream().map(Field::getName).toList().equals(output.writeColumnNames())) {
            throw new IllegalArgumentException("Original logical schema differs from allocated ordered columns");
        }
        try {
            var bytes = new ByteArrayOutputStream();
            try (var channel = new WriteChannel(Channels.newChannel(bytes))) {
                MessageSerializer.serialize(channel, logicalSchema);
                ArrowStreamWriter.writeEndOfStream(channel, IpcOption.DEFAULT);
            }
            return new NativeOriginalArrowInputAllocation(output, bytes.toByteArray(),
                    maximumRows, maximumObjectBytes, maximumTotalBytes, maximumObjects);
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot freeze original logical Arrow metadata", impossible);
        }
    }

    /** Decode only the complete metadata stream observed at the original Native schema boundary. */
    public static Schema openSchema(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        int eosLength = 2 * Integer.BYTES;
        if (bytes.length <= eosLength || bytes.length > 16 * 1024 * 1024) {
            throw new IllegalArgumentException("Original Arrow allocation requires a complete metadata stream");
        }
        var eos = ByteBuffer.wrap(bytes, bytes.length - eosLength, eosLength);
        if (eos.getInt() != MessageSerializer.IPC_CONTINUATION_TOKEN || eos.getInt() != 0) {
            throw new IllegalArgumentException("Original Arrow allocation requires a complete metadata stream");
        }
        try (var channel = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(bytes)))) {
            var schema = MessageSerializer.deserializeSchema(channel);
            if (channel.bytesRead() != bytes.length - eosLength || schema.getFields().isEmpty()) {
                throw new IllegalArgumentException("Original Arrow allocation contains other than schema metadata");
            }
            return schema;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Invalid original Arrow schema metadata", malformed);
        }
    }

    /** Compare the connector-owned fields exactly; the optional host-owned reference is
     * separately bound to the actual parent, logical field and original V156 allocation. */
    public static boolean matchesConnectorAllocation(NativeOriginalArrowInputAllocation original,
            org.pangrova.protocol.v2.LanceWriteBinding binding) {
        if (!binding.hasOriginalInputAllocation()) return false;
        var retained = binding.getOriginalInputAllocation();
        if (retained.hasRetainedMedia()) {
            org.pangrova.protocol.catalog.NativeLanceBlobCodec.requireOriginalInput(
                    retained.getRetainedMedia(), binding);
            requireRetainedMediaField(retained, retained.getRetainedMedia().getDestinationColumn());
        }
        if (retained.hasRetainedFile()) {
            requireRetainedFile(binding, retained.getRetainedFile().getExecutionId(),
                    binding.getBaseSnapshot().getTenantId());
        }
        return encode(original).equals(retained.toBuilder().clearRetainedMedia().clearRetainedFile().build());
    }

    /** Attach the actual private selected media to its original logical allocation before V156 issuance. */
    public static org.pangrova.protocol.v2.WriteOutputBinding attachRetainedMedia(
            org.pangrova.protocol.v2.WriteOutputBinding original,
            org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput media) {
        var lance = original.getLance();
        if (!original.hasLance() || !lance.hasOriginalInputAllocation() || lance.hasOriginalInputTask()
                || lance.getOriginalInputAllocation().hasRetainedMedia()
                || lance.getOriginalInputAllocation().hasRetainedFile()) {
            throw new IllegalArgumentException("Retained media requires the original unbound Arrow allocation");
        }
        requireRetainedMediaField(lance.getOriginalInputAllocation(), media.getDestinationColumn());
        var bound = lance.toBuilder().setOriginalInputAllocation(lance.getOriginalInputAllocation().toBuilder()
                .setRetainedMedia(media)).build();
        org.pangrova.protocol.catalog.NativeLanceBlobCodec.requireOriginalInput(media, bound);
        return original.toBuilder().setLance(bound).build();
    }

    /** Bind one already authorized, exact FILE before issuing the single original S3 APPEND task. */
    public static WriteOutputBinding attachRetainedFile(WriteOutputBinding original, OriginalRetainedFile file) {
        var lance = original.getLance();
        var allocation = lance.getOriginalInputAllocation();
        if (!lance.hasOriginalInputAllocation() || lance.hasOriginalInputTask() || allocation.hasRetainedFile()) {
            throw new IllegalArgumentException("Retained FILE requires the unbound original allocation");
        }
        var bound = lance.toBuilder().setOriginalInputAllocation(allocation.toBuilder().setRetainedFile(file.wire()))
                .build();
        requireRetainedFile(bound, file.executionId(), file.snapshot().tenant());
        return original.toBuilder().setLance(bound).build();
    }

    /** Recheck the same original Worker and catalog witness. This method grants no storage access. */
    public static void requireRetainedFile(LanceWriteBinding write, String executionId, String tenantId) {
        if (!write.hasBaseSnapshot() || !write.getDatasetUri().startsWith("s3://")
                || write.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                || write.getExpectedReadVersion() <= 0
                || write.getBaseSnapshot().getVersion() != write.getExpectedReadVersion()
                || !write.getBaseSnapshot().getDatasetUri().equals(write.getDatasetUri())) {
            throw new IllegalArgumentException("Retained FILE requires its accepted S3 APPEND parent");
        }
        // Only the already issued destination APPEND may carry the typed extent marker.
        // The separate held FILE source still goes through OriginalRetainedFile.require.
        var parent = write.getBaseSnapshot().getClosureProfileValue() == 2
                ? SourceSnapshotCodec.decodeExtent(write.getBaseSnapshot(), write.getCatalog())
                : SourceSnapshotCodec.decode(write.getBaseSnapshot(), write.getCatalog());
        requireFileAllocation(write.getOriginalInputAllocation(), parent, executionId, tenantId);
    }

    static void requireFileAllocation(OriginalArrowInputAllocation allocation,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot parent, String executionId, String tenantId) {
        var file = OriginalRetainedFile.require(allocation.getRetainedFile(), executionId, tenantId);
        if (file.revision().sizeBytes() > allocation.getMaximumObjectBytes()) {
            throw new IllegalArgumentException("Retained FILE exceeds the original object allocation");
        }
        if (allocation.hasRetainedMedia() || allocation.getMaximumRows() != 1
                || !parent.tenant().equals(tenantId) || !parent.datasetUri().startsWith("s3://")
                || parent.exactRevisionScopeSha256().isEmpty()
                || parent.tableId().equals(file.snapshot().tableId())
                || parent.datasetUri().equals(file.snapshot().datasetUri())
                || !allocation.getWriteColumnNamesList().contains(file.destination())
                || !allocation.getLogicalSchemaSha256().equals(
                        ProtocolChecksums.sha256(allocation.getLogicalSchemaIpc()))) {
            throw new IllegalArgumentException("Retained FILE requires a separate held source and one Blob row");
        }
        requireRetainedMediaField(allocation, file.destination());
    }

    private static void requireRetainedMediaField(OriginalArrowInputAllocation input, String selectedColumn) {
        var schema = openSchema(input.getLogicalSchemaIpc().toByteArray());
        var mediaFields = schema.getFields().stream().filter(field ->
                "lance.blob.v2".equals(field.getMetadata().get("ARROW:extension:name"))).toList();
        if (mediaFields.size() != 1 || !mediaFields.get(0).getName().equals(selectedColumn)) {
            throw new IllegalArgumentException("Retained media differs from the frozen singleton logical field");
        }
    }

    /** The Native recipient independently opens this full metadata-only stream and exact digest. */
    public static OriginalArrowInputAllocation encode(NativeOriginalArrowInputAllocation allocation) {
        var output = allocation.output();
        var logical = ByteString.copyFrom(allocation.logicalSchemaIpc());
        return OriginalArrowInputAllocation.newBuilder().setWriteId(output.writeId())
                .setGeneration(output.generation())
                .setDatasetSchemaFenceSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(output.schemaFenceSha256())))
                .addAllWriteColumnNames(output.writeColumnNames())
                .setLogicalSchemaIpc(logical).setLogicalSchemaSha256(ProtocolChecksums.sha256(logical))
                .setMaximumRows(allocation.maximumRows()).setMaximumObjectBytes(allocation.maximumObjectBytes())
                .setMaximumTotalBytes(allocation.maximumTotalBytes())
                .setMaximumObjects(allocation.maximumObjects()).build();
    }
}
