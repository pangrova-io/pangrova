package org.pangrova.planner.analysis;

import com.google.common.collect.ImmutableList;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalAsofJoin;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.pangrova.planner.sqlnode.ExplicitTemporalJoin;
import org.pangrova.protocol.substrait.TemporalMatchContract;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;

/** One explicit temporal match lowered into home-bucket references and necessary observation halos. */
final class TemporalHaloPlanning {
    private TemporalHaloPlanning() {}

    static OptionalLong explicit(LogicalAsofJoin join) {
        return join.getHints().stream()
                .filter(hint -> hint.hintName.equals(ExplicitTemporalJoin.PLANNER_HINT) && hint.listOptions.size() == 7)
                .mapToLong(hint -> Long.parseLong(hint.listOptions.get(6))).findFirst();
    }

    static Expanded expand(LogicalAsofJoin original, long width) {
        var binding = original.getHints().stream()
                .filter(hint -> hint.hintName.equals(ExplicitTemporalJoin.PLANNER_HINT)).findFirst().orElseThrow();
        long tolerance = Long.parseLong(binding.listOptions.get(2));
        boolean nearest = Boolean.parseBoolean(binding.listOptions.get(3));
        if (width < 2 || width > Long.MAX_VALUE / 2 || tolerance < 0 || width <= tolerance
                || original.analyzeCondition().leftKeys.size() >= TemporalMatchContract.MAX_GROUP_KEYS) {
            throw new IllegalArgumentException("ASOF time bucket requires width > tolerance and one spare group key");
        }
        RelNode left = original.getLeft();
        RelNode right = original.getRight();
        int l = left.getRowType().getFieldCount();
        int r = right.getRowType().getFieldCount();
        if (!(original.getMatchCondition() instanceof RexCall time)
                || time.getKind() != SqlKind.GREATER_THAN_OR_EQUAL
                || !(time.operands.get(0) instanceof RexInputRef referenceTime)
                || !(time.operands.get(1) instanceof RexInputRef observationTime)
                || referenceTime.getIndex() >= l || observationTime.getIndex() < l
                || referenceTime.getType().getSqlTypeName() != SqlTypeName.BIGINT
                || observationTime.getType().getSqlTypeName() != SqlTypeName.BIGINT) {
            throw new IllegalArgumentException("ASOF time buckets require direct BIGINT temporal fields");
        }
        RexBuilder rex = original.getCluster().getRexBuilder();
        RexNode refTime = rex.makeInputRef(left, referenceTime.getIndex());
        RexNode obsTime = rex.makeInputRef(right, observationTime.getIndex() - l);
        RelNode home = append(left, homeBucket(rex, refTime, width), "$temporal_home");
        // The pinned Native lateral table function requires one direct input
        // field and its canonical "val" output. Append a local constant bound
        // to the original observation row; this does not add a source scan.
        var seriesInput = observationSeriesInput(right, literal(rex, nearest ? -1 : 0));
        RelNode expanded = new TemporalHaloSeries(seriesInput, nearest);
        RexNode offset = rex.makeInputRef(expanded, r + 1);
        RexNode obsHome = homeBucket(rex, obsTime, width);
        RexNode pos = floorRemainder(rex, obsTime, width);
        RexNode candidate = arithmetic(rex, obsHome, offset, SqlStdOperatorTable.PLUS);
        RexNode isHome = eq(rex, offset, literal(rex, 0));
        RexNode following = rex.makeCall(SqlStdOperatorTable.AND,
                eq(rex, offset, literal(rex, 1)),
                rex.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, pos, literal(rex, width - tolerance)),
                rex.makeCall(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, candidate,
                        literal(rex, Math.floorDiv(Long.MAX_VALUE, width))));
        RexNode eligible = rex.makeCall(SqlStdOperatorTable.OR, isHome, following);
        if (nearest) {
            RexNode preceding = rex.makeCall(SqlStdOperatorTable.AND,
                    eq(rex, offset, literal(rex, -1)),
                    rex.makeCall(SqlStdOperatorTable.LESS_THAN, pos, literal(rex, tolerance)),
                    rex.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, candidate,
                            literal(rex, Math.floorDiv(Long.MIN_VALUE, width))));
            eligible = rex.makeCall(SqlStdOperatorTable.OR, eligible, preceding);
        }
        var filtered = LogicalFilter.create(expanded, eligible);
        var obsFields = new ArrayList<RexNode>();
        for (int i = 0; i < r; ++i) obsFields.add(rex.makeInputRef(filtered, i));
        obsFields.add(candidate);
        var obsNames = new ArrayList<>(right.getRowType().getFieldNames());
        obsNames.add("$temporal_home");
        RelNode halos = LogicalProject.create(filtered, List.of(), obsFields, obsNames);
        var moveRight = new RexShuttle() {
            @Override
            public RexNode visitInputRef(RexInputRef ref) {
                return ref.getIndex() < l ? ref : new RexInputRef(ref.getIndex() + 1, ref.getType());
            }
        };
        var shifted = original.getCondition().accept(moveRight);
        var bucketEquality = eq(rex, rex.makeInputRef(home.getRowType().getFieldList().get(l).getType(), l),
                new RexInputRef(l + 1 + r, halos.getRowType().getFieldList().get(r).getType()));
        var condition = rex.makeCall(SqlStdOperatorTable.AND, shifted, bucketEquality);
        // The original typed V2 matcher sees one additional equality and the same
        // original tie ordinals, tolerance, per-task resource grant and publication fence.
        var hints = original.getHints().stream().map(hint -> hint == binding
                ? RelHint.builder(hint.hintName).hintOptions(hint.listOptions.subList(0, 6)).build() : hint).toList();
        var match = LogicalAsofJoin.create(home, halos, hints, condition,
                original.getMatchCondition().accept(moveRight), original.getJoinType(), ImmutableList.of());
        return new Expanded(match, original.getRowType(), l, r);
    }

    record Expanded(LogicalAsofJoin match, RelDataType resultType, int leftWidth, int rightWidth) {
        RelNode project(RelNode result) {
            var rex = result.getCluster().getRexBuilder();
            var fields = new ArrayList<RexNode>();
            for (int i = 0; i < leftWidth; ++i) fields.add(rex.makeInputRef(result, i));
            for (int i = 0; i < rightWidth; ++i) fields.add(rex.makeInputRef(result, leftWidth + 1 + i));
            return LogicalProject.create(result, List.of(), fields, resultType);
        }
    }

    private static RelNode observationSeriesInput(RelNode input, RexNode start) {
        var rex = input.getCluster().getRexBuilder();
        var fields = new ArrayList<RexNode>();
        var names = new ArrayList<String>();
        for (int i = 0; i < input.getRowType().getFieldCount(); ++i) {
            fields.add(rex.makeInputRef(input, i));
            // The Native series reserves "val". Preserve payload ordinals and
            // restore original names only after the internal series is removed.
            names.add("$temporal_observation_" + i);
        }
        fields.add(start);
        names.add("$temporal_halo_start");
        return LogicalProject.create(input, List.of(), fields, names);
    }

    private static RelNode append(RelNode input, RexNode value, String name) {
        var rex = input.getCluster().getRexBuilder();
        var fields = new ArrayList<RexNode>();
        for (int i = 0; i < input.getRowType().getFieldCount(); ++i) fields.add(rex.makeInputRef(input, i));
        fields.add(value);
        var names = new ArrayList<>(input.getRowType().getFieldNames());
        names.add(name);
        return LogicalProject.create(input, List.of(), fields, names);
    }

    private static RexNode homeBucket(RexBuilder rex, RexNode time, long width) {
        RexNode divisor = literal(rex, width);
        RexNode quotient = arithmetic(rex, time, divisor, SqlStdOperatorTable.DIVIDE);
        RexNode remainder = arithmetic(rex, time, divisor, SqlStdOperatorTable.MOD);
        RexNode negative = rex.makeCall(SqlStdOperatorTable.LESS_THAN, remainder, literal(rex, 0));
        return rex.makeCall(quotient.getType(), SqlStdOperatorTable.CASE, List.of(negative,
                arithmetic(rex, quotient, literal(rex, 1), SqlStdOperatorTable.MINUS), quotient));
    }

    private static RexNode floorRemainder(RexBuilder rex, RexNode time, long width) {
        RexNode divisor = literal(rex, width);
        RexNode remainder = arithmetic(rex, time, divisor, SqlStdOperatorTable.MOD);
        RexNode negative = rex.makeCall(SqlStdOperatorTable.LESS_THAN, remainder, literal(rex, 0));
        return rex.makeCall(remainder.getType(), SqlStdOperatorTable.CASE, List.of(negative,
                arithmetic(rex, remainder, divisor, SqlStdOperatorTable.PLUS), remainder));
    }

    private static RexNode arithmetic(RexBuilder rex, RexNode left, RexNode right,
            org.apache.calcite.sql.SqlOperator op) {
        var type = rex.getTypeFactory().createTypeWithNullability(
                rex.getTypeFactory().createSqlType(SqlTypeName.BIGINT),
                left.getType().isNullable() || right.getType().isNullable());
        return rex.makeCall(type, op, List.of(left, right));
    }

    private static RexNode literal(RexBuilder rex, long n) {
        return rex.makeExactLiteral(BigDecimal.valueOf(n), rex.getTypeFactory().createSqlType(SqlTypeName.BIGINT));
    }

    private static RexNode eq(RexBuilder rex, RexNode a, RexNode b) {
        return rex.makeCall(SqlStdOperatorTable.EQUALS, a, b);
    }
}
