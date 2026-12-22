package org.pangrova.planner.extension;

import com.google.protobuf.Any;
import io.substrait.expression.Expression;
import io.substrait.relation.Extension;
import io.substrait.relation.Rel;
import io.substrait.relation.RelProtoConverter;
import io.substrait.type.NamedStruct;
import io.substrait.type.Type;

import java.util.List;

/** A correlated series preserves the complete input prefix and appends one BIGINT. */
public record LateralGenerateSeriesRelDetail(String planNodeId, List<Expression> arguments,
                                             NamedStruct outputSchema) implements Extension.SingleRelDetail {
    public LateralGenerateSeriesRelDetail {
        arguments = List.copyOf(arguments);
        if (arguments.size() < 2 || arguments.size() > 3) {
            throw new IllegalArgumentException("GENERATE_SERIES requires 2 or 3 arguments");
        }
    }

    @Override
    public Type.Struct deriveRecordType(Rel input) {
        var prefix = input.getRecordType().fields();
        var fields = outputSchema.struct().fields();
        if (fields.size() != prefix.size() + 1 || !fields.subList(0, prefix.size()).equals(prefix)) {
            throw new IllegalArgumentException("GENERATE_SERIES must retain the input schema");
        }
        return outputSchema.struct();
    }

    @Override
    public Any toProto(RelProtoConverter converter) {
        return GenerateSeriesRelDetail.pack(converter, planNodeId, outputSchema, arguments);
    }
}
