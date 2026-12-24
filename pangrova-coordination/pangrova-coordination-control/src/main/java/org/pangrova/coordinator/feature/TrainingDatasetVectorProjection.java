package org.pangrova.coordinator.feature;

import io.substrait.proto.NamedStruct;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.parser.build.type.RawSqlTypeParser;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.types.enums.VectorElementType;

/** Evaluates the original planner VECTOR contract without inferring dimensions from a physical LIST. */
final class TrainingDatasetVectorProjection {
    private TrainingDatasetVectorProjection() {}

    static boolean declared(String name) {
        var trimmed = name.stripLeading();
        return trimmed.regionMatches(true, 0, "VECTOR", 0, "VECTOR".length());
    }

    static void verifyDeclaration(String declaration) {
        if (!(RawSqlTypeParser.parse(declaration) instanceof DataTypeSpec.VectorType vector)) {
            throw invalid();
        }
        String element = vector.elementType() == VectorElementType.DOUBLE
                ? VectorLogicalType.FLOAT64 : VectorLogicalType.FLOAT32;
        if (!declaration.equals(VectorLogicalType.create(vector.dimension(), element, true, false).getCanonicalSql())) {
            throw invalid();
        }
    }

    /** The existing single independent stage supplies the exact dimension and both nullabilities to Flight. */
    static void requireCompiled(String declaration, AuthorizedRelation relation, NamedStruct schema, int ordinal) {
        verifyDeclaration(declaration);
        var stages = relation.stageGraph().stages();
        if (stages.size() != 1 || !stages.get(0).outputNames().equals(relation.outputNames())
                || !declaration.equals(relation.outputTypeNames().get(ordinal))) {
            throw invalid();
        }
        requireLogicalColumn(declaration, relation, schema, ordinal, stages.get(0).resultColumnTypes());
    }

    static void requireLogicalColumn(String declaration, AuthorizedRelation relation, NamedStruct schema, int ordinal,
            java.util.List<org.pangrova.protocol.v2.ResultColumnLogicalType> columns) {
        verifyDeclaration(declaration);
        if (!declaration.equals(relation.outputTypeNames().get(ordinal))) throw invalid();
        var logical = columns.stream()
                .filter(column -> column.getColumnIndex() == ordinal).findFirst().orElseThrow(
                        TrainingDatasetVectorProjection::invalid).getLogicalType();
        VectorLogicalType.requireStorageDimension(logical);
        if (!declaration.equals(logical.getCanonicalSql())
                || !logical.getSubstraitType().equals(schema.getStruct().getTypes(ordinal))) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException(
                "Training Dataset VECTOR requires the original canonical dimension and element type");
    }
}
