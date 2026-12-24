package org.pangrova.protocol.type;

import com.google.protobuf.ByteString;
import io.substrait.proto.NamedStruct;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ResultColumnLogicalType;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/** Exact optional logical VECTOR commitment for existing ordered tabular output and reads. */
public final class TabularVectorSchemaContract {
    private static final int MAX_TYPED_COLUMNS = 256;
    private static final byte[] DOMAIN = "pangrova.tabular-vector-logical-types-v1".getBytes(StandardCharsets.UTF_8);

    private TabularVectorSchemaContract() {}

    /** Empty retains the original physical-only contract. Nonempty is ordered and exact, never inferred from a LIST. */
    public static ByteString commitment(NamedStruct schema, List<ResultColumnLogicalType> columns) {
        if (columns.isEmpty()) return ByteString.EMPTY;
        if (!schema.hasStruct() || columns.size() > MAX_TYPED_COLUMNS
                || columns.size() > schema.getStruct().getTypesCount()
                || !schema.getUnknownFields().asMap().isEmpty()) {
            throw invalid();
        }
        MessageDigest digest = sha256();
        frame(digest, DOMAIN);
        frame(digest, schema.toByteArray());
        number(digest, columns.size());
        int previous = -1;
        for (var column : columns) {
            int ordinal = column.getColumnIndex();
            if (ordinal <= previous || ordinal >= schema.getStruct().getTypesCount()
                    || !column.hasLogicalType() || !column.getUnknownFields().asMap().isEmpty()
                    || !column.getLogicalType().getSubstraitType().equals(schema.getStruct().getTypes(ordinal))) {
                throw invalid();
            }
            VectorLogicalType.requireStorageDimension(column.getLogicalType());
            number(digest, ordinal);
            frame(digest, column.getLogicalType().toByteArray());
            previous = ordinal;
        }
        return ByteString.copyFrom(digest.digest());
    }

    /** The same logical vector contract, remapped only through the original named projection. */
    public static List<ResultColumnLogicalType> project(NamedStruct source, List<ResultColumnLogicalType> columns,
            List<String> projection) {
        commitment(source, columns);
        var names = SubstraitRelationLayout.topLevelNames(source);
        var byName = new java.util.HashMap<String, Integer>();
        for (int i = 0; i < names.size(); i++) {
            if (names.get(i).isBlank() || byName.putIfAbsent(names.get(i), i) != null) throw invalid();
        }
        var byOrdinal = new java.util.HashMap<Integer, ResultColumnLogicalType>();
        for (var column : columns) byOrdinal.put(column.getColumnIndex(), column);
        var projected = new ArrayList<ResultColumnLogicalType>();
        var unique = new java.util.HashSet<String>();
        for (int ordinal = 0; ordinal < projection.size(); ordinal++) {
            Integer sourceOrdinal = byName.get(projection.get(ordinal));
            if (sourceOrdinal == null || !unique.add(projection.get(ordinal))) throw invalid();
            var column = byOrdinal.get(sourceOrdinal);
            if (column != null) projected.add(column.toBuilder().setColumnIndex(ordinal).build());
        }
        return List.copyOf(projected);
    }

    /** A legacy sink cannot attest a typed row contract it never implemented. */
    public static void requireSinkRole(OperatorBinding binding) {
        boolean role = binding.getCapability().equals(BuiltInCapabilityCatalog.tabularExportTypedVectorPlanRef());
        boolean typed = binding.hasOutputArtifact()
                && binding.getOutputArtifact().getTabularOutputLogicalTypesCount() != 0;
        if (role != typed) throw invalid();
        if (typed) {
            var output = binding.getOutputArtifact();
            if (output.getTabularOutputCohort() != org.pangrova.protocol.v2.TabularOutputCohort
                    .TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1 || !output.hasTabularOutputSchema()) {
                throw invalid();
            }
            commitment(output.getTabularOutputSchema(), output.getTabularOutputLogicalTypesList());
        }
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static void frame(MessageDigest digest, byte[] bytes) {
        number(digest, bytes.length);
        digest.update(bytes);
    }

    private static void number(MessageDigest digest, int value) {
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value).array());
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Tabular VECTOR requires its exact canonical schema, ordinals and role");
    }
}
