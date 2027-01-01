package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.ExecutionBehavior;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;

import java.util.List;

/** Recognizes a compiler-folded, typed, source-free empty relation, not an undecodable literal plan. */
final class PaimonEmptyLiteralPlan {
    private static final int MAX_COLUMNS = 256;

    private PaimonEmptyLiteralPlan() {}

    static boolean matches(ByteString wire, List<String> columns) {
        if (columns.isEmpty() || columns.size() > MAX_COLUMNS
                || columns.stream().anyMatch(String::isBlank)
                || columns.stream().distinct().count() != columns.size()) return false;
        try {
            var plan = SubstraitPlanCodec.parse(wire);
            if (plan.getRelationsCount() != 1) return false;
            var root = plan.getRelations(0).getRoot();
            var schema = root.getInput().getRead().getBaseSchema();
            if (root.getNamesCount() != columns.size() || !root.getNamesList().equals(schema.getNamesList())
                    || root.getNamesList().stream().anyMatch(String::isBlank)
                    || schema.getStruct().getTypesCount() != columns.size()) return false;
            var struct = Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED);
            for (var type : schema.getStruct().getTypesList()) {
                if (!primitive(type)) return false;
                struct.addTypes(type);
            }
            var read = ReadRel.newBuilder().setCommon(RelCommon.newBuilder()
                            .setDirect(RelCommon.Direct.getDefaultInstance()))
                    .setBaseSchema(NamedStruct.newBuilder().addAllNames(root.getNamesList()).setStruct(struct))
                    .setVirtualTable(ReadRel.VirtualTable.getDefaultInstance());
            var canonical = Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                    .setExecutionBehavior(ExecutionBehavior.newBuilder().setVariableEvalMode(
                            ExecutionBehavior.VariableEvaluationMode.VARIABLE_EVALUATION_MODE_PER_PLAN))
                    .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                            .addAllNames(root.getNamesList()).setInput(Rel.newBuilder().setRead(read)))).build();
            return canonical.equals(plan);
        } catch (InvalidProtocolBufferException invalid) {
            return false;
        }
    }

    /** Closed scalar layouts only; a type variation, extension or deferred type is not evidence. */
    private static boolean primitive(Type type) {
        for (var n : List.of(Type.Nullability.NULLABILITY_REQUIRED, Type.Nullability.NULLABILITY_NULLABLE)) {
            var expected = Type.newBuilder();
            switch (type.getKindCase()) {
                case I8 -> expected.setI8(Type.I8.newBuilder().setNullability(n));
                case I16 -> expected.setI16(Type.I16.newBuilder().setNullability(n));
                case I32 -> expected.setI32(Type.I32.newBuilder().setNullability(n));
                case I64 -> expected.setI64(Type.I64.newBuilder().setNullability(n));
                case STRING -> expected.setString(Type.String.newBuilder().setNullability(n));
                case BOOL -> expected.setBool(Type.Boolean.newBuilder().setNullability(n));
                default -> { return false; }
            }
            if (expected.build().equals(type)) return true;
        }
        return false;
    }
}
