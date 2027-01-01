package org.pangrova.protocol.catalog;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Expression;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.Rel;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.CapabilityInvocation;
import org.pangrova.protocol.v2.NamedExpressionArgument;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TableFunctionDetail;

/** The bounded observation-side series emitted by TemporalHaloPlanning, never an arbitrary lateral function. */
final class RemoteTemporalHalo {
    private RemoteTemporalHalo() {}

    static void require(Rel root, Rel relation) {
        var exchange = root.getExchange();
        var output = exchange.getInput().getProject();
        var filter = output.getInput().getFilter();
        var series = relation.getExtensionSingle();
        if (!exchange.hasScatterByFields() || !filter.getInput().equals(relation)
                || !filter.hasCondition() || filter.getCommon().hasEmit() || series.getCommon().hasEmit()
                || !series.getInput().hasProject()) throw denied();
        var input = series.getInput().getProject();
        int width = input.getExpressionsCount() - 1;
        // A group key, time, sequence and observation ID occupy distinct payload slots.
        if (width < 4 || output.getExpressionsCount() != width + 1) throw denied();
        requireProjection(input, width, width);
        requireProjection(output, width + 2, width);
        var first = input.getExpressions(width);
        if (!first.equals(literal(-1)) && !first.equals(literal(0))) throw denied();
        var offset = SubstraitRelationLayout.rootFieldReference(width + 1);
        var candidate = output.getExpressions(width).getScalarFunction();
        if (candidate.getArgumentsCount() != 2 || !candidate.getArguments(1).getValue().equals(offset)
                || !usesOffset(filter.getCondition(), offset, 0)) throw denied();
        var keys = exchange.getScatterByFields().getFieldsList().stream()
                .map(key -> key.getDirectReference().getStructField().getField()).toList();
        if (keys.size() < 2 || keys.size() > org.pangrova.protocol.substrait.TemporalMatchContract.MAX_GROUP_KEYS
                || !keys.contains(width) || keys.stream().distinct().count() != keys.size()
                || keys.stream().anyMatch(key -> key < 0 || key > width)) {
            throw denied();
        }
        var detail = unpack(series.getDetail());
        var names = SubstraitRelationLayout.topLevelNames(detail.getOutputSchema());
        var fields = detail.getOutputSchema().getStruct().getTypesList();
        if (names.size() != width + 2 || fields.size() != names.size()
                || !names.get(width).equals("$temporal_halo_start") || !names.get(width + 1).equals("val")
                || !fields.get(width).hasI64() || !fields.get(width + 1).hasI64()
                || !detail.getPlanNodeId().matches("generate_series_[0-9]{1,10}")) throw denied();
        for (int i = 0; i < width; ++i) {
            if (!names.get(i).equals("$temporal_observation_" + i)) throw denied();
        }
        var projected = SubstraitRelationLayout.describe(series.getInput()).outputSchema();
        if (!fields.subList(0, width + 1).equals(projected.getStruct().getTypesList())) throw denied();
        var invocation = CapabilityInvocation.newBuilder()
                .setCapability(BuiltInCapabilityCatalog.generateSeriesPlanRef())
                .addArguments(NamedExpressionArgument.newBuilder().setName("start")
                        .setExpression(SubstraitRelationLayout.rootFieldReference(width)))
                .addArguments(NamedExpressionArgument.newBuilder().setName("stop").setExpression(literal(1)));
        var expected = RelationDetailEnvelope.newBuilder().setSchemaVersion(1)
                .setTableFunction(TableFunctionDetail.newBuilder().setPlanNodeId(detail.getPlanNodeId())
                        .setInvocation(invocation).setOutputSchema(detail.getOutputSchema())).build();
        if (!series.getDetail().equals(Any.pack(expected))) throw denied();
    }

    private static TableFunctionDetail unpack(Any detail) {
        try {
            return detail.unpack(RelationDetailEnvelope.class).getTableFunction();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Invalid observation halo detail", malformed);
        }
    }

    private static void requireProjection(ProjectRel project, int inputWidth, int payloadWidth) {
        var emit = project.getCommon().getEmit().getOutputMappingList();
        if (emit.size() != payloadWidth + 1) throw denied();
        for (int i = 0; i <= payloadWidth; i++) {
            if (emit.get(i) != inputWidth + i || i < payloadWidth
                    && !project.getExpressions(i).equals(SubstraitRelationLayout.rootFieldReference(i))) throw denied();
        }
    }

    private static Expression literal(long value) {
        return Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(value)).build();
    }

    private static boolean usesOffset(Expression expr, Expression offset, int depth) {
        if (expr.equals(offset)) return true;
        if (!expr.hasScalarFunction() || depth >= 16) return false;
        return expr.getScalarFunction().getArgumentsList().stream()
                .anyMatch(arg -> arg.hasValue() && usesOffset(arg.getValue(), offset, depth + 1));
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected the bounded temporal observation halo");
    }
}
