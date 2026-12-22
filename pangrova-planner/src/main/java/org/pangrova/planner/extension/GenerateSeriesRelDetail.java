package org.pangrova.planner.extension;

import com.google.protobuf.Any;
import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.relation.Extension;
import io.substrait.relation.RelProtoConverter;
import io.substrait.type.NamedStruct;
import io.substrait.type.Type;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.CapabilityInvocation;
import org.pangrova.protocol.v2.NamedExpressionArgument;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TableFunctionDetail;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalTableFunctionScan;
import org.apache.calcite.rex.RexCall;

import java.util.List;
import java.util.Optional;

/** Zero-input Native series source with one declared BIGINT output column. */
public record GenerateSeriesRelDetail(String planNodeId, List<Long> arguments,
                                      NamedStruct outputSchema) implements Extension.LeafRelDetail {
    public GenerateSeriesRelDetail {
        arguments = List.copyOf(arguments);
        if (arguments.size() != 2 && arguments.size() != 3) {
            throw new IllegalArgumentException("GENERATE_SERIES requires 2 or 3 arguments");
        }
        if (arguments.size() == 3 && arguments.get(2) == 0) {
            throw new IllegalArgumentException("GENERATE_SERIES: step must not be zero");
        }
    }

    /** The Calcite scan has no children even when its bounds reference the left input. */
    public static Optional<RexCall> invocation(RelNode node) {
        if (node instanceof LogicalTableFunctionScan scan && scan.getInputs().isEmpty()
                && scan.getCall() instanceof RexCall call
                && call.getOperator().getName().equalsIgnoreCase("GENERATE_SERIES")) {
            return Optional.of(call);
        }
        return Optional.empty();
    }

    @Override
    public Type.Struct deriveRecordType() {
        return outputSchema.struct();
    }

    @Override
    public Any toProto(RelProtoConverter converter) {
        return pack(converter, planNodeId, outputSchema,
                arguments.stream().map(value -> ExpressionCreator.i64(false, value)).toList());
    }

    static Any pack(RelProtoConverter converter, String planNodeId, NamedStruct outputSchema,
                    List<? extends Expression> arguments) {
        var invocation = CapabilityInvocation.newBuilder()
                .setCapability(BuiltInCapabilityCatalog.generateSeriesPlanRef());
        String[] names = {"start", "stop", "step"};
        for (int i = 0; i < arguments.size(); i++) {
            invocation.addArguments(NamedExpressionArgument.newBuilder().setName(names[i])
                    .setExpression(converter.getExpressionProtoConverter()
                            .toProto(arguments.get(i))));
        }
        var detail = TableFunctionDetail.newBuilder().setPlanNodeId(planNodeId)
                .setInvocation(invocation)
                .setOutputSchema(outputSchema.toProto(converter.getTypeProtoConverter()));
        return Any.pack(RelationDetailEnvelope.newBuilder().setSchemaVersion(1)
                .setTableFunction(detail).build());
    }
}
