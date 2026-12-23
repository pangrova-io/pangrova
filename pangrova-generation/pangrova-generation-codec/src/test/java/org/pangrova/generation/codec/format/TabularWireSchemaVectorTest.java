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

    private static TabularWireSchema receipt(String dimension, FloatingPointPrecision precision,
            boolean childNullable, boolean nullable) throws Exception {
        var element = new Field("item", new FieldType(childNullable, new ArrowType.FloatingPoint(precision), null),
                List.of());
        var metadata = dimension.isEmpty() ? Map.<String, String>of()
                : Map.of("ARROW:extension:name", "pangrova.vector", "ARROW:extension:metadata", dimension);
        var field = new Field("embedding", new FieldType(nullable, ArrowType.List.INSTANCE, null, metadata),
                List.of(element));
        var bytes = new ByteArrayOutputStream();
        try (var channel = new WriteChannel(Channels.newChannel(bytes))) {
            MessageSerializer.serialize(channel, new Schema(List.of(field)));
            ArrowStreamWriter.writeEndOfStream(channel, IpcOption.DEFAULT);
        }
        var stream = ByteString.copyFrom(bytes.toByteArray());
        return TabularWireSchema.from(ArtifactWorkReport.newBuilder()
                .setTabularArrowSchemaIpc(stream).setTabularArrowSchemaIpcSha256(ProtocolChecksums.sha256(stream).getDigest())
                .build()).orElseThrow();
    }
}
