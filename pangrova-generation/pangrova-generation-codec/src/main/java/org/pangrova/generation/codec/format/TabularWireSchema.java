package org.pangrova.generation.codec.format;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.arrow.SchemaOnlyIpc;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.protocol.type.VectorLogicalType;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import io.substrait.proto.Type;

import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** Physical schema evidence, not a data lease or the logical Substrait digest. */
public final class TabularWireSchema {
    public static final int MAX_BYTES = 1024 * 1024;
    private final String sha256;
    private final ByteString ipc;
    private final List<String> columns;

    private TabularWireSchema(ByteString digest, ByteString ipc) {
        if (digest.size() != 32 || ipc.size() > MAX_BYTES) {
            throw new IllegalArgumentException("Invalid bounded tabular Arrow schema receipt");
        }
        this.sha256 = HexFormat.of().formatHex(digest.toByteArray());
        this.ipc = ipc;
        if (ipc.isEmpty()) {
            columns = List.of();
        } else {
            byte[] bytes = ipc.toByteArray();
            if (!Sha256Digests.matchesSha256(bytes, sha256)) {
                throw new IllegalArgumentException("Tabular Arrow schema digest differs from its exact stream");
            }
            columns = SchemaOnlyIpc.open(bytes, MAX_BYTES).getFields().stream().map(field -> field.getName()).toList();
        }
    }

    static Optional<TabularWireSchema> from(ArtifactWorkReport work) {
        var digest = work.getTabularArrowSchemaIpcSha256();
        var stream = work.getTabularArrowSchemaIpc();
        return digest.isEmpty() && stream.isEmpty() ? Optional.empty()
                : Optional.of(new TabularWireSchema(digest, stream));
    }

    public String sha256() {
        return sha256;
    }

    /** Public metadata encoding for the representative page only. */
    public String ipcBase64() {
        if (ipc.isEmpty()) {
            throw new IllegalStateException("Only the representative terminal page contains the schema");
        }
        return Base64.getEncoder().encodeToString(ipc.toByteArray());
    }

    public void requireSource(boolean representative, List<String> expectedColumns) {
        if (representative == ipc.isEmpty() || (representative && !columns.equals(expectedColumns))) {
            throw new IllegalArgumentException("Tabular Arrow schema differs from its frozen terminal page or columns");
        }
    }
    /** Typed representative schema must preserve actual Flight field metadata, not infer VECTOR from LIST. */
    public void requireLogicalTypes(List<ResultColumnLogicalType> types) {
        if (types.isEmpty()) return;
        var fields = SchemaOnlyIpc.open(ipc.toByteArray(), MAX_BYTES).getFields();
        for (var column : types) {
            int dimension = VectorLogicalType.requireStorageDimension(column.getLogicalType());
            if (column.getColumnIndex() < 0 || column.getColumnIndex() >= fields.size()) throw invalidLogicalType();
            var field = fields.get(column.getColumnIndex());
            var list = column.getLogicalType().getSubstraitType().getList();
            var child = list.getType();
            var precision = child.hasFp32() ? FloatingPointPrecision.SINGLE : FloatingPointPrecision.DOUBLE;
            var childNullability = child.hasFp32() ? child.getFp32().getNullability()
                    : child.getFp64().getNullability();
            if (!(field.getType() instanceof ArrowType.List) || field.getChildren().size() != 1
                    || field.isNullable() != (list.getNullability() == Type.Nullability.NULLABILITY_NULLABLE)
                    || !"pangrova.vector".equals(field.getMetadata().get("ARROW:extension:name"))
                    || !Integer.toString(dimension).equals(field.getMetadata().get("ARROW:extension:metadata"))) {
                throw invalidLogicalType();
            }
            var element = field.getChildren().get(0);
            if (!(element.getType() instanceof ArrowType.FloatingPoint floating)
                    || floating.getPrecision() != precision
                    || element.isNullable() != (childNullability == Type.Nullability.NULLABILITY_NULLABLE)) {
                throw invalidLogicalType();
            }
        }
    }

    private static IllegalArgumentException invalidLogicalType() {
        return new IllegalArgumentException("Tabular Arrow VECTOR differs from its exact logical commitment");
    }
}
