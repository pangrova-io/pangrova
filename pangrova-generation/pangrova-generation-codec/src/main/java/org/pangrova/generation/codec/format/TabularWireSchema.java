package org.pangrova.generation.codec.format;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.arrow.SchemaOnlyIpc;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.protocol.type.VectorLogicalType;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import io.substrait.proto.Type;

import java.util.ArrayDeque;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Physical schema evidence, not a data lease or the logical Substrait digest. */
public final class TabularWireSchema {
    public static final int MAX_BYTES = 1024 * 1024;
    private final String sha256;
    private final ByteString ipc;
    private final List<String> columns;
    private final List<Field> fields;

    private TabularWireSchema(ByteString digest, ByteString ipc) {
        if (digest.size() != 32 || ipc.size() > MAX_BYTES) {
            throw new IllegalArgumentException("Invalid bounded tabular Arrow schema receipt");
        }
        this.sha256 = HexFormat.of().formatHex(digest.toByteArray());
        this.ipc = ipc;
        if (ipc.isEmpty()) {
            fields = List.of();
            columns = List.of();
        } else {
            byte[] bytes = ipc.toByteArray();
            if (!Sha256Digests.matchesSha256(bytes, sha256)) {
                throw new IllegalArgumentException("Tabular Arrow schema digest differs from its exact stream");
            }
            fields = List.copyOf(SchemaOnlyIpc.open(bytes, MAX_BYTES).getFields());
            columns = fields.stream().map(Field::getName).toList();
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

    boolean hasIpc() {
        return !ipc.isEmpty();
    }

    public void requireSource(boolean representative, List<String> expectedColumns) {
        if (representative == ipc.isEmpty() || (representative && !columns.equals(expectedColumns))) {
            throw new IllegalArgumentException("Tabular Arrow schema differs from its frozen terminal page or columns");
        }
    }
    /** Representative schema has exactly the committed top-level VECTOR fields, not inferred LIST types. */
    public void requireLogicalTypes(List<ResultColumnLogicalType> types) {
        if (ipc.isEmpty()) throw invalidLogicalType();
        var declared = new HashSet<Integer>();
        for (var column : types) {
            if (column.getColumnIndex() < 0 || column.getColumnIndex() >= fields.size()
                    || !declared.add(column.getColumnIndex())) throw invalidLogicalType();
            requireVectorField(column);
        }
        requireExactVectorMetadata(declared);
    }

    private void requireVectorField(ResultColumnLogicalType column) {
        int dimension = VectorLogicalType.requireStorageDimension(column.getLogicalType());
        var field = fields.get(column.getColumnIndex());
        var list = column.getLogicalType().getSubstraitType().getList();
        var child = list.getType();
        var precision = child.hasFp32() ? FloatingPointPrecision.SINGLE : FloatingPointPrecision.DOUBLE;
        var childNullability = child.hasFp32() ? child.getFp32().getNullability()
                : child.getFp64().getNullability();
        if (!(field.getType() instanceof ArrowType.List) || field.getChildren().size() != 1
                || field.isNullable() != (list.getNullability() == Type.Nullability.NULLABILITY_NULLABLE)
                || !isVector(field)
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

    private void requireExactVectorMetadata(Set<Integer> declared) {
        for (int ordinal = 0; ordinal < fields.size(); ordinal++) {
            var field = fields.get(ordinal);
            if (isVector(field) != declared.contains(ordinal)) throw invalidLogicalType();
            // This contract has no logical declaration for a nested VECTOR field. Do not
            // permit metadata to silently reinterpret an ordinary nested physical field.
            var children = new ArrayDeque<>(field.getChildren());
            while (!children.isEmpty()) {
                var child = children.removeFirst();
                if (isVector(child)) throw invalidLogicalType();
                children.addAll(child.getChildren());
            }
        }
    }

    private static boolean isVector(Field field) {
        return "pangrova.vector".equals(field.getMetadata().get("ARROW:extension:name"));
    }

    private static IllegalArgumentException invalidLogicalType() {
        return new IllegalArgumentException("Tabular Arrow VECTOR differs from its exact logical commitment");
    }
}
