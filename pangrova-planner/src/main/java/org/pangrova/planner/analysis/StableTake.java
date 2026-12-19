package org.pangrova.planner.analysis;

import com.google.common.collect.ImmutableList;
import org.apache.calcite.prepare.RelOptTableImpl;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.planner.metadata.PlanTable;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

final class StableTake {
    private StableTake() {}

    static RelNode take(RelNode source, List<Long> ids, long version, String ordinal) {
        if (ids.isEmpty() || ids.size() > PlannedQuery.MAX_STABLE_TAKE_ROWS
                || ids.stream().anyMatch(id -> id < 0)
                || version <= 0 || source.getRowType().getFieldNames().stream().anyMatch(ordinal::equalsIgnoreCase)) {
            throw new IllegalArgumentException("Invalid ordered row selection");
        }
        var cluster = source.getCluster();
        var builder = cluster.getRexBuilder();
        // Keep the hidden key after every authorized field and below the final projection.
        // A VALUES row identifies each request occurrence, including repeated logical IDs.
        var extended = appendIdentity(source, version);
        int width = source.getRowType().getFieldCount();
        var tuples = ImmutableList.<ImmutableList<RexLiteral>>builder();
        for (int i = 0; i < ids.size(); i++) {
            tuples.add(ImmutableList.of(builder.makeBigintLiteral(BigDecimal.valueOf(ids.get(i))),
                    builder.makeBigintLiteral(BigDecimal.valueOf(i + 1L))));
        }
        var type = cluster.getTypeFactory().builder().add("requestedId", SqlTypeName.BIGINT)
                .add("requestedPosition", SqlTypeName.BIGINT).build();
        var values = LogicalValues.create(cluster, type, tuples.build());
        var condition = builder.makeCall(SqlStdOperatorTable.EQUALS, RexInputRef.of(width, extended.getRowType()),
                builder.makeInputRef(type.getFieldList().get(0).getType(), width + 1));
        var matches = LogicalJoin.create(extended, values, List.of(), condition, Set.of(), JoinRelType.INNER);
        var fields = new ArrayList<RexNode>();
        for (int i = 0; i < width; i++) fields.add(RexInputRef.of(i, matches.getRowType()));
        fields.add(RexInputRef.of(width + 2, matches.getRowType()));
        var names = new ArrayList<>(source.getRowType().getFieldNames());
        names.add(ordinal);
        var projection = LogicalProject.create(matches, List.of(), fields, names);
        return LogicalSort.create(projection, RelCollations.of(new RelFieldCollation(width)), null, null);
    }

    private static RelNode appendIdentity(RelNode node, long version) {
        if (node instanceof LogicalFilter filter) {
            return filter.copy(filter.getTraitSet(), appendIdentity(filter.getInput(), version), filter.getCondition());
        }
        if (node instanceof LogicalProject project && !project.containsOver() && project.getVariablesSet().isEmpty()) {
            var extended = appendIdentity(project.getInput(), version);
            var expressions = new ArrayList<RexNode>(project.getProjects());
            expressions.add(RexInputRef.of(extended.getRowType().getFieldCount() - 1, extended.getRowType()));
            var names = new ArrayList<>(project.getRowType().getFieldNames());
            names.add(PlanTable.STABLE_ROW_ID);
            return LogicalProject.create(extended, project.getHints(), expressions, names);
        }
        if (!(node instanceof LogicalTableScan scan) || !(scan.getTable() instanceof RelOptTableImpl table)) {
            throw new IllegalArgumentException("Stable take needs one protected projection");
        }
        var selection = table.unwrap(ConnectorReadSelection.class);
        if (selection == null || selection.state() != ReadSnapshotState.SNAPSHOT
                || selection.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || !selection.handle().supportsStableRowTake()
                || selection.handle().incrementalRange().isPresent()
                || selection.snapshotId().orElseThrow() != version
                || scan.getRowType().getFieldNames().stream().anyMatch(PlanTable.STABLE_ROW_ID::equalsIgnoreCase)) {
            throw new IllegalArgumentException("Stable take requires an exact selected snapshot");
        }
        var extended = scan.getCluster().getTypeFactory().builder().addAll(scan.getRowType().getFieldList())
                .add(PlanTable.STABLE_ROW_ID, SqlTypeName.BIGINT).nullable(false).build();
        return LogicalTableScan.create(scan.getCluster(), table.copy(extended), scan.getHints());
    }
}
