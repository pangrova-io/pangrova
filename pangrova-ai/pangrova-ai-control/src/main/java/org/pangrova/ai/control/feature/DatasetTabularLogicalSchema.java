package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Type;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.type.TabularVectorSchemaContract;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ResultColumnLogicalType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Reconstructs only explicitly declared VECTOR types from the original immutable Dataset owner. */
public final class DatasetTabularLogicalSchema {
    private static final Pattern VECTOR = Pattern.compile("VECTOR\\(([1-9][0-9]*)(,DOUBLE)?\\)");

    private DatasetTabularLogicalSchema() {}

    /** Validates the original immutable declaration against the exact committed dependency vector. */
    public static List<ResultColumnLogicalType> require(TrainingDatasetLifecycleStore.Definition definition,
            String schemaJson, Map<String, String> snapshots, GenerationDependencySet dependencies) {
        try {
            JsonNode declared = CanonicalJsonMapper.readTree(schemaJson);
            if (dependencies.hasOutputSchema(snapshots, definition.outputSchemaSha256())) {
                for (var value : declared) {
                    if (value.isTextual() && value.textValue().startsWith("VECTOR")) throw invalid();
                }
                return List.of();
            }
            NamedStruct physical = NamedStruct.parseFrom(Base64.getDecoder().decode(definition.outputSchemaBase64()));
            if ((snapshots.size() != 1 && (snapshots.size() != 2 || !definition.publicMaterializedVector(2)))
                    || !declared.isObject() || declared.size() != definition.columns().size()
                    || !SubstraitRelationLayout.topLevelNames(physical).equals(definition.columns())
                    || !Sha256Digests.matchesSha256(physical.toByteArray(), definition.outputSchemaSha256())) {
                throw invalid();
            }
            var logical = new ArrayList<ResultColumnLogicalType>();
            for (int ordinal = 0; ordinal < definition.columns().size(); ordinal++) {
                var value = declared.get(definition.columns().get(ordinal));
                if (value == null || !value.isTextual()) throw invalid();
                String type = value.textValue();
                if (!type.startsWith("VECTOR")) continue;
                logical.add(column(ordinal, type, physical.getStruct().getTypes(ordinal)));
            }
            requireDependency(physical, logical, snapshots, definition.outputSchemaSha256(), dependencies);
            return List.copyOf(logical);
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Malformed immutable Dataset logical schema", malformed);
        }
    }

    private static ResultColumnLogicalType column(int ordinal, String type, Type storage) {
        var match = VECTOR.matcher(type);
        if (!match.matches() || !storage.hasList()) throw invalid();
        var list = storage.getList();
        boolean doubles = match.group(2) != null;
        var child = list.getType();
        if (doubles ? !child.hasFp64() : !child.hasFp32()) throw invalid();
        var logicalType = VectorLogicalType.create(Integer.parseInt(match.group(1)),
                doubles ? VectorLogicalType.FLOAT64 : VectorLogicalType.FLOAT32,
                list.getNullability() == Type.Nullability.NULLABILITY_NULLABLE,
                (doubles ? child.getFp64().getNullability() : child.getFp32().getNullability())
                        == Type.Nullability.NULLABILITY_NULLABLE);
        if (!logicalType.getSubstraitType().equals(storage)) throw invalid();
        return ResultColumnLogicalType.newBuilder().setColumnIndex(ordinal).setLogicalType(logicalType).build();
    }

    /** The read path rechecks the exact source and physical/logical schema identity before dispatch. */
    public static void requireDependency(NamedStruct schema, List<ResultColumnLogicalType> logical,
            Map<String, String> snapshots, String schemaSha256, GenerationDependencySet dependencies) {
        var digest = TabularVectorSchemaContract.commitment(schema, logical);
        var expected = digest.isEmpty()
                ? GenerationDependencySet.sourceSnapshotsWithOutputSchema(snapshots, schemaSha256)
                : GenerationDependencySet.sourceSnapshotsWithTypedOutputSchema(snapshots, schemaSha256,
                        HexFormat.of().formatHex(digest.toByteArray()));
        if (!expected.equals(dependencies)) throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Training Dataset export differs from its frozen source or logical schema");
    }
}
