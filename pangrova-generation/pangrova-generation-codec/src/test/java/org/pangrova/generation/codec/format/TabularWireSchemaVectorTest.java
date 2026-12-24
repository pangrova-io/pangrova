package org.pangrova.generation.codec.format;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.ResultColumnLogicalType;

import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TabularWireSchemaVectorTest {
    private static final List<ResultColumnLogicalType> LOGICAL = List.of(ResultColumnLogicalType.newBuilder()
            .setColumnIndex(0).setLogicalType(VectorLogicalType.create(3)).build());

    @Test
    void requiresOriginalFlightVectorMetadataAndExactNullability() throws Exception {
        receipt("3", FloatingPointPrecision.SINGLE, false, true).requireLogicalTypes(LOGICAL);
        assertThatThrownBy(() -> receipt("4", FloatingPointPrecision.SINGLE, false, true).requireLogicalTypes(LOGICAL))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> receipt("3", FloatingPointPrecision.DOUBLE, false, true).requireLogicalTypes(LOGICAL))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> receipt("3", FloatingPointPrecision.SINGLE, true, true).requireLogicalTypes(LOGICAL))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> receipt("3", FloatingPointPrecision.SINGLE, false, false).requireLogicalTypes(LOGICAL))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> receipt("", FloatingPointPrecision.SINGLE, false, true).requireLogicalTypes(LOGICAL))
                .isInstanceOf(IllegalArgumentException.class);
        receipt("", FloatingPointPrecision.SINGLE, false, true).requireLogicalTypes(List.of());
    }

    @Test
    void uncommittedVectorMetadataCannotAppearInAnOrdinaryOrPartialTypedReceipt() throws Exception {
        var declared = field("embedding", "3", FloatingPointPrecision.SINGLE, false, true);
        var uncommitted = field("other", "3", FloatingPointPrecision.SINGLE, false, true);
        var ordinary = field("other", "", FloatingPointPrecision.SINGLE, false, true);
        assertThatThrownBy(() -> receipt(List.of(declared)).requireLogicalTypes(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> receipt(List.of(declared, uncommitted)).requireLogicalTypes(LOGICAL))
                .isInstanceOf(IllegalArgumentException.class);
        receipt(List.of(declared, ordinary)).requireLogicalTypes(LOGICAL);
        receipt(List.of(ordinary)).requireLogicalTypes(List.of());
        var otherExtension = new Field("tensor", new FieldType(true, ArrowType.Binary.INSTANCE, null,
                Map.of("ARROW:extension:name", "other.extension", "ARROW:extension:metadata", "opaque")), List.of());
        receipt(List.of(ordinary, otherExtension)).requireLogicalTypes(List.of());
    }

    @Test
    void nestedUncommittedVectorMetadataAndDuplicateLogicalOrdinalsAreRejected() throws Exception {
        var declared = field("embedding", "3", FloatingPointPrecision.SINGLE, false, true);
        var nested = new Field("struct", FieldType.nullable(ArrowType.Struct.INSTANCE),
                List.of(field("child", "3", FloatingPointPrecision.SINGLE, false, true)));
        assertThatThrownBy(() -> receipt(List.of(nested)).requireLogicalTypes(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> receipt(List.of(declared, nested)).requireLogicalTypes(LOGICAL))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> receipt(List.of(declared)).requireLogicalTypes(List.of(LOGICAL.get(0), LOGICAL.get(0))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static TabularWireSchema receipt(String dimension, FloatingPointPrecision precision,
            boolean childNullable, boolean nullable) throws Exception {
        return receipt(List.of(field("embedding", dimension, precision, childNullable, nullable)));
    }

    private static Field field(String name, String dimension, FloatingPointPrecision precision,
            boolean childNullable, boolean nullable) {
        var element = new Field("item", new FieldType(childNullable, new ArrowType.FloatingPoint(precision), null),
                List.of());
        var metadata = dimension.isEmpty() ? Map.<String, String>of()
                : Map.of("ARROW:extension:name", "pangrova.vector", "ARROW:extension:metadata", dimension);
        return new Field(name, new FieldType(nullable, ArrowType.List.INSTANCE, null, metadata), List.of(element));
    }

    private static TabularWireSchema receipt(List<Field> fields) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var channel = new WriteChannel(Channels.newChannel(bytes))) {
            MessageSerializer.serialize(channel, new Schema(fields));
            ArrowStreamWriter.writeEndOfStream(channel, IpcOption.DEFAULT);
        }
        var stream = ByteString.copyFrom(bytes.toByteArray());
        return TabularWireSchema.from(ArtifactWorkReport.newBuilder()
                .setTabularArrowSchemaIpc(stream).setTabularArrowSchemaIpcSha256(ProtocolChecksums.sha256(stream).getDigest())
                .build()).orElseThrow();
    }
}
