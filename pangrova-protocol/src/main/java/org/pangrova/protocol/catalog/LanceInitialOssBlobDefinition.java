package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.arrow.vector.types.pojo.Field;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.security.MessageDigest;

/** Definition and frozen wire classification solely for original, private OSS Blob CREATE at version zero. */
public final class LanceInitialOssBlobDefinition {
    private LanceInitialOssBlobDefinition() {}

    /** Exact empty definition and actual connector's already observed bounded original input metadata. */
    public static void requireInitialOssDefinition(SourceTableState table,
            NativeOriginalArrowInputAllocation original) {
        var output = original.output();
        if (!table.datasetUri().startsWith("oss://") || table.version() != 0 || table.rows() != 0
                || table.revision() != 1 || table.generation() != 1 || !table.datasetUri().equals(output.datasetUri())
                || output.operation() != NativeWriteOperation.CREATE
                || output.readVersion() != 0 || !MessageDigest.isEqual(
                        table.schemaSha256(), output.schemaFenceSha256())) {
            throw new IllegalArgumentException("Original private OSS Blob requires its exact initial definition");
        }
        var schema = OriginalArrowInputAllocationCodec.openSchema(
                original.logicalSchemaIpc());
        if (!"true".equals(schema.getCustomMetadata().get("lance.blob.managed"))
                || !schema.getFields().stream().map(Field::getName).toList()
                        .equals(output.writeColumnNames())
                || schema.getFields().stream().filter(field -> "lance.blob.v2".equals(
                        field.getMetadata().get("ARROW:extension:name"))).count() != 1) {
            throw new IllegalArgumentException("Original private OSS Blob logical definition differs");
        }
    }

    /** Pure shape of the explicitly retained private initial OSS Blob write, never an admission grant. */
    public static boolean isInitialOssCreate(byte[] writeBinding) {
        try {
            var output = WriteOutputBinding.parseFrom(writeBinding);
            var lance = output.getLance();
            return MessageDigest.isEqual(writeBinding, output.toByteArray())
                    && output.getUnknownFields().asMap().isEmpty() && output.hasLance()
                    && lance.getUnknownFields().asMap().isEmpty() && lance.hasOriginalInputAllocation()
                    && !lance.hasOriginalInputTask()
                    && !lance.hasOrdinaryFile() && lance.getDatasetUri().startsWith("oss://")
                    && lance.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                    && lance.getExpectedReadVersion() == 0 && !lance.hasBaseSnapshot()
                    && !lance.getOriginalInputAllocation().hasRetainedMedia()
                    && !lance.getOriginalInputAllocation().hasRetainedFile();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Lance write binding", malformed);
        }
    }
}
