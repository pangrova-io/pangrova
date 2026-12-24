package org.pangrova.planner.substrait;

import com.google.protobuf.Any;
import io.substrait.relation.Extension;
import io.substrait.relation.ExtensionMulti;
import io.substrait.relation.Rel;
import io.substrait.relation.RelProtoConverter;
import io.substrait.type.Type;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalAsofJoin;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.pangrova.planner.sqlnode.ExplicitTemporalJoin;
import org.pangrova.protocol.substrait.TemporalMatchContract;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TemporalMatchDetail;
import org.pangrova.protocol.v2.TemporalMatchKey;
import org.pangrova.protocol.v2.TemporalMatchMode;

import java.util.List;

/** The one authorized lowering of Calcite ASOF to the bounded Native relation. */
final class TemporalMatchConverter {
    private TemporalMatchConverter() {}

    static Rel convert(LogicalAsofJoin join, Rel reference, Rel observations, Type.Struct output) {
        int leftWidth = join.getLeft().getRowType().getFieldCount();
        if ((join.getJoinType() != JoinRelType.ASOF && join.getJoinType() != JoinRelType.LEFT_ASOF)
                || !join.getVariablesSet().isEmpty() || !join.getSystemFieldList().isEmpty()) {
            throw invalid("requires an uncorrelated explicit ASOF relation");
        }
        if (!(join.getMatchCondition() instanceof RexCall time)
                || time.getKind() != SqlKind.GREATER_THAN_OR_EQUAL || time.getOperands().size() != 2) {
            throw invalid("MATCH_CONDITION must be reference.time_ns >= observation.time_ns");
        }
        var detail = TemporalMatchDetail.newBuilder().setPlanNodeId("asof-" + join.getId())
                .setReferenceTimeOrdinal(referenceOrdinal(time.operands.get(0), leftWidth))
                .setObservationTimeOrdinal(observationOrdinal(time.operands.get(1), leftWidth))
                .setLeftOuter(join.getJoinType() == JoinRelType.LEFT_ASOF)
                .setMaxInputRows(TemporalMatchContract.MAX_INPUT_ROWS)
                .setMaxInputBytes(TemporalMatchContract.MAX_INPUT_BYTES);
        var bindings = join.getHints().stream()
                .filter(hint -> hint.hintName.equals(ExplicitTemporalJoin.PLANNER_HINT)).toList();
        if (bindings.size() != 1 || !List.of(4, 6).contains(bindings.get(0).listOptions.size())) {
            throw invalid("requires the anchored original temporal syntax binding");
        }
        boolean v2 = bindings.get(0).listOptions.size() == 6;
        bindArguments(bindings.get(0).listOptions, detail);
        for (var conjunct : RelOptUtil.conjunctions(join.getCondition())) {
            if (!(conjunct instanceof RexCall call) || call.getKind() != SqlKind.EQUALS
                    || call.getOperands().size() != 2) {
                throw invalid("ON supports only cross-input BIGINT equality");
            }
            var a = call.operands.get(0);
            var b = call.operands.get(1);
            if (a instanceof RexInputRef left && left.getIndex() >= leftWidth) {
                var swapped = a;
                a = b;
                b = swapped;
            }
            detail.addGroupKeys(TemporalMatchKey.newBuilder()
                    .setReferenceOrdinal(referenceOrdinal(a, leftWidth))
                    .setObservationOrdinal(observationOrdinal(b, leftWidth)));
        }
        return ExtensionMulti.from(new TemporalMatchEnvelope(detail.build(), output, v2 ? 2 : 1),
                reference, observations).build();
    }

    private record TemporalMatchEnvelope(TemporalMatchDetail detail, Type.Struct output, int version)
            implements Extension.MultiRelDetail {
        @Override
        public Type.Struct deriveRecordType(List<Rel> inputs) {
            if (inputs.size() != 2) throw invalid("requires two exact relational inputs");
            return output;
        }

        @Override
        public Any toProto(RelProtoConverter converter) {
            return Any.pack(RelationDetailEnvelope.newBuilder().setSchemaVersion(version)
                    .setTemporalMatch(detail).build());
        }
    }

    private static void bindArguments(List<String> args, TemporalMatchDetail.Builder detail) {
        try {
            if (!"true".equals(args.get(3)) && !"false".equals(args.get(3))) throw invalid("unknown temporal mode");
            detail.setObservationSequenceOrdinal(Integer.parseInt(args.get(0)))
                    .setObservationIdOrdinal(Integer.parseInt(args.get(1)))
                    .setToleranceNs(Long.parseLong(args.get(2)))
                    .setMode(Boolean.parseBoolean(args.get(3)) ? TemporalMatchMode.TEMPORAL_MATCH_MODE_NEAREST
                            : TemporalMatchMode.TEMPORAL_MATCH_MODE_AT_OR_BEFORE);
            if (args.size() == 6) {
                long rows = Long.parseLong(args.get(4));
                long bytes = Long.parseLong(args.get(5));
                if (rows <= 0 || bytes <= 0) throw invalid("resource budget must be positive");
                detail.setMaxInputRows(rows).setMaxInputBytes(bytes);
            }
        } catch (NumberFormatException malformed) {
            throw invalid("invalid anchored temporal binding");
        }
    }

    private static int referenceOrdinal(RexNode node, int leftWidth) {
        if (!(node instanceof RexInputRef ref) || ref.getIndex() >= leftWidth) {
            throw invalid("requires a direct reference-side field");
        }
        return ref.getIndex();
    }

    private static int observationOrdinal(RexNode node, int leftWidth) {
        if (!(node instanceof RexInputRef ref) || ref.getIndex() < leftWidth) {
            throw invalid("requires a direct observation-side field");
        }
        return ref.getIndex() - leftWidth;
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("ASOF " + reason);
    }
}
