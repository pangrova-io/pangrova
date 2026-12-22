package org.pangrova.planner.substrait;

import org.pangrova.planner.substrait.enums.OriginalMergeAction;
import org.pangrova.connector.api.enums.DeleteMutationMode;
import org.pangrova.connector.api.enums.MergeMutationMode;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalTableModify;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexInterpreter;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.security.api.policy.Role;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.mask.ColumnMask;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.testing.testkit.security.mask.InMemoryEnrichedColumnMaskStore;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.persistence.security.api.rowfilter.RowPolicyStore;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests actual policy application and the relation consumed by the Native COW writer. */
class DmlCopyOnWritePolicyTest {
    private static final UserIdentity WRITER = new UserIdentity("writer", Set.of(), Map.of(), Instant.EPOCH);

    @Test
    void originalMergeRejectsVolatileActionExpressionsBeforeWorkerIssuance() {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("target_rows", matchedTable());
        schema.add("source_rows", table());
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(new PangrovaPlanner(schema),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        var sql = "MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET id = CAST(RAND() * 100 AS BIGINT) "
                + "WHEN NOT MATCHED THEN INSERT (id, tenant, score) VALUES (s.id, s.tenant, s.score)";
        var statement = (org.pangrova.parser.api.ast.statement.dml.MergeStatement) compiler.parseToAst(sql);
        var authority = authority(true, false);
        var protectedQuery = compiler.compileStatementToPlannedQuery(statement)
                .applyColumnMasks(new ColumnMaskApplier(authority), WRITER)
                .applyRowFilters(new RowFilterApplier(authority), WRITER);
        assertThatThrownBy(() -> protectedQuery.withOriginalMergeActions(statement))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("stable protected source");
    }

    @Test
    void originalMergeProtectedCompilationAndDistributedWriteRootRemainExact() {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("target_rows", matchedTable());
        schema.add("source_rows", table());
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(new PangrovaPlanner(schema),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        var sql = "MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET id = s.tenant, score = s.score "
                + "WHEN NOT MATCHED THEN INSERT (id, tenant, score) VALUES (s.id, s.tenant, s.score)";
        var authority = authority(true, true);
        var statement = (org.pangrova.parser.api.ast.statement.dml.MergeStatement) compiler.parseToAst(sql);
        var protectedQuery = compiler.compileStatementToPlannedQuery(statement)
                .applyColumnMasks(new ColumnMaskApplier(authority), WRITER)
                .applyRowFilters(new RowFilterApplier(authority), WRITER)
                .withOriginalMergeActions(statement);
        assertThat(protectedQuery.observeWriteInput(compiler).serialized().planBytes()).isNotEmpty();
        var graph = protectedQuery.fragmentForCluster(12);
        assertThat(graph.transfers()).hasSize(6);
        var terminal = graph.stages().stream().filter(stage -> stage.taskType().equals("OUTPUT")).toList();
        assertThat(terminal).singleElement().satisfies(stage -> {
            assertThat(stage.parallelism()).isEqualTo(1);
            var root = (LogicalTableModify) stage.fragment().relNode();
            assertThat(root.explain()).doesNotContain("TableScan").contains("PangrovaExchangeInput");
            assertThat(OriginalMergeAction.selected(root)).isEqualTo(OriginalMergeAction.UPDATE_INSERT);
            var wire = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(
                    stage.fragment().toSubstraitBytes(compiler));
            var tree = org.pangrova.protocol.substrait.SubstraitRelationLayout.describeTree(
                    wire.getRelations(0).getRoot().getInput());
            var exchanges = new java.util.ArrayList<String>();
            for (var rel : tree.relations()) {
                if (rel.hasExtensionLeaf()) {
                    var detail = rel.getExtensionLeaf().getDetail()
                            .unpack(org.pangrova.protocol.v2.RelationDetailEnvelope.class);
                    exchanges.add(detail.getExchangeInput().getExchangeId());
                }
            }
            assertThat(exchanges).doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(
                    graph.transfers().stream().map(edge -> edge.exchangeId()).toList());
            assertThat(tree.relations()).filteredOn(rel -> rel.hasJoin() && rel.getJoin().getType()
                    == io.substrait.proto.JoinRel.JoinType.JOIN_TYPE_LEFT_SINGLE).hasSize(2);
        });
    }

    @Test
    void originalMergeDeleteAndInsertHaveDistinctTypedActions() {
        var proof = orderedMerge("MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                + "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, tenant, score) "
                + "VALUES(s.id, s.tenant, s.score)", true, false);
        assertThat(proof.explain()).contains("LogicalSort", "LogicalUnion", "LogicalFilter");
    }

    @Test
    void originalMergeUpdatesSupportKeyRelocationAndProtectedValues() {
        var proof = orderedMerge("MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET id = s.score, score = s.score", true, true);
        assertThat(proof.explain()).contains("LogicalSort", "LogicalUnion", "CASE");
    }

    @Test
    void originalMergeSameKeyUpdateAndInsertRemainOneTypedCohort() {
        var proof = orderedMerge("MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET score = s.score WHEN NOT MATCHED THEN INSERT (id, tenant, score) "
                + "VALUES(s.id, s.tenant, s.score)", false, false);
        assertThat(proof.explain()).contains("LogicalSort", "LogicalUnion");
    }

    private static RelNode orderedMerge(String sql, boolean rowPolicy, boolean mask) {
        var protectedPlan = protectedPlan(sql, rowPolicy, mask, true);
        var parser = new PangrovaPlanner(CalciteSchema.createRootSchema(false));
        var ast = (org.pangrova.parser.api.ast.statement.dml.MergeStatement) parser.parseToAst(sql);
        var selected = OriginalMergeAction.attach(protectedPlan, ast);
        assertThat(OriginalMergeAction.selected(selected)).isNotEqualTo(OriginalMergeAction.NONE);
        var copied = selected.copy(selected.getTraitSet(), selected.getInputs());
        assertThat(OriginalMergeAction.selected(copied)).isEqualTo(OriginalMergeAction.selected(selected));
        var proof = MergeMutationLowering.lower(copied, OriginalMergeAction.selected(copied));
        assertThat(proof.explain()).contains("SingleMatch");
        assertThat(proof.getRowType().getFieldNames()).containsExactly("id", "tenant", "score",
                "__pangrova_mutation_action");
        assertThat(proof.getRowType().getFieldList().get(3).getType().getSqlTypeName()).isEqualTo(SqlTypeName.INTEGER);
        assertThat(new SubstraitPlanSerializer().serialize(new SubstraitConverter().convert(copied))).isNotEmpty();
        return proof;
    }

    @Test
    void fileOnlyWriterGathersSelectResultsWithoutMovingLiteralValues() {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("target_rows", table());
        schema.add("source_rows", table());
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(new PangrovaPlanner(schema),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        var select = compiler.compileStatementToPlannedQuery(compiler.parseToAst(
                "INSERT INTO target_rows SELECT id, tenant, score FROM source_rows WHERE score > 0"));
        var graph = select.withIsolatedWriteInputs().fragmentForCluster(12);
        assertThat(graph.transfers()).hasSize(1);
        assertThat(graph.stages()).hasSize(2).allSatisfy(stage -> {
            assertThat(stage.fragment().toSubstraitBytes(compiler)).isNotEmpty();
            var plan = stage.fragment().relNode().explain();
            if (stage.taskType().equals("OUTPUT")) {
                assertThat(plan).contains("LogicalTableModify", "PangrovaExchangeInput").doesNotContain("TableScan");
            } else {
                assertThat(plan).contains("TableScan").doesNotContain("TableModify");
            }
        });
        var values = compiler.compileStatementToPlannedQuery(
                compiler.parseToAst("INSERT INTO target_rows VALUES (1, 2, 3)"));
        assertThat(values.withIsolatedWriteInputs()).isSameAs(values);
    }

    @Test
    void derivedMergeSourceRetainsBothUnderlyingReadsAndItsAlias() {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("target_rows", table());
        schema.add("first_rows", table());
        schema.add("second_rows", table());
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(new PangrovaPlanner(schema),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        var sql = "MERGE INTO target_rows t USING (SELECT * FROM first_rows UNION ALL SELECT * FROM second_rows) s "
                + "ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, tenant, score) VALUES (s.id, s.tenant, s.score)";
        var compiled = compiler.compileStatementToPlannedQuery(compiler.parseToAst(sql));
        assertThat(compiled.splitSources()).extracting(source -> source.tableName())
                .containsExactlyInAnyOrder("target_rows", "first_rows", "second_rows");
        var graph = compiled.withIsolatedWriteInputs().fragmentForCluster(12);
        assertThat(graph.stages()).allSatisfy(stage ->
                assertThat(stage.fragment().toSubstraitBytes(compiler)).isNotEmpty());
    }

    @Test
    void firstPublicationMergeGathersScansWithoutClaimingStableRows() {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("target_rows", selectedTable(new ConnectorTableHandle() { }, true));
        schema.add("source_rows", table());
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(new PangrovaPlanner(schema),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        var sql = "MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                + "WHEN NOT MATCHED THEN INSERT (id, tenant, score) VALUES (s.id, s.tenant, s.score)";
        var compiled = compiler.compileStatementToPlannedQuery(compiler.parseToAst(sql));
        var graph = compiled.withIsolatedWriteInputs().fragmentForCluster(12);
        assertThat(graph.transfers()).hasSize(2);
        assertThat(graph.stages()).filteredOn(stage -> stage.taskType().equals("OUTPUT"))
                .singleElement().satisfies(stage -> {
                    assertThat(stage.fragment().toSubstraitBytes(compiler)).isNotEmpty();
                    assertThat(stage.fragment().relNode().explain())
                            .contains("PangrovaExchangeInput").doesNotContain("TableScan");
                });
    }

    @Test
    void insertOnlyMergeReadsBothTablesOutsideTheStableRowWriterLease() {
        var schema = CalciteSchema.createRootSchema(false);
        record Version(long number) implements ConnectorTableHandle {
            @Override public boolean requiresStableRowIdentity() { return true; }
        }
        schema.add("target_rows", selectedTable(new Version(1)));
        schema.add("source_rows", table());
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(new PangrovaPlanner(schema),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        var sql = "MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                + "WHEN NOT MATCHED THEN INSERT (id, tenant, score) VALUES (s.id, s.tenant, s.score)";
        var statement = (org.pangrova.parser.api.ast.statement.dml.MergeStatement) compiler.parseToAst(sql);
        var access = authority(false, false);
        var compiled = compiler.compileStatementToPlannedQuery(statement)
                .applyColumnMasks(new ColumnMaskApplier(access), WRITER)
                .applyRowFilters(new RowFilterApplier(access), WRITER)
                .withOriginalMergeActions(statement);
        compiled.requireCurrentMergeTarget(new Version(1));
        assertThatThrownBy(() -> compiled.requireCurrentMergeTarget(new Version(2)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("target changed");
        assertThatThrownBy(() -> compiled.requireCurrentMergeTarget(new ConnectorTableHandle() { }))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("target changed");
        var graph = compiled.fragmentForCluster(12);
        assertThat(graph.transfers()).hasSize(2);
        assertThat(graph.stages()).hasSize(3).allSatisfy(stage -> {
            assertThat(stage.fragment().toSubstraitBytes(compiler)).isNotEmpty();
            var plan = stage.fragment().relNode().explain();
            if (stage.taskType().equals("OUTPUT")) {
                assertThat(stage.parallelism()).isEqualTo(1);
                assertThat(plan).contains("LogicalTableModify", "PangrovaExchangeInput").doesNotContain("TableScan");
            } else {
                assertThat(plan).contains("TableScan").doesNotContain("TableModify");
            }
        });
    }

    @Test
    void matchedDeleteReadsProtectedRowsBeforeTheFencedWriter() {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("target_rows", matchedTable());
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(new PangrovaPlanner(schema),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        var access = authority(true, true);
        var graph = compiler.compileStatementToPlannedQuery(
                        compiler.parseToAst("DELETE FROM target_rows WHERE score > 0"))
                .applyColumnMasks(new ColumnMaskApplier(access), WRITER)
                .applyRowFilters(new RowFilterApplier(access), WRITER)
                .fragmentForCluster(12);
        assertThat(graph.transfers()).hasSize(1);
        assertThat(graph.stages()).hasSize(2).allSatisfy(stage -> {
            assertThat(stage.fragment().toSubstraitBytes(compiler)).isNotEmpty();
            var plan = stage.fragment().relNode().explain();
            if (stage.taskType().equals("OUTPUT")) {
                assertThat(stage.parallelism()).isEqualTo(1);
                assertThat(plan).contains("LogicalTableModify", "PangrovaExchangeInput").doesNotContain("TableScan");
            } else {
                assertThat(plan).contains("LogicalFilter", "TableScan").doesNotContain("TableModify");
            }
        });
    }

    @Test
    void qualifiedMatchedDeleteUsesOnlyOriginalVisibleRowsWithoutInversion() {
        var sql = "DELETE FROM target_rows WHERE id > 1";
        var matched = (LogicalFilter) lowered(sql, true, false, true);
        assertThat(matched.getInput()).isInstanceOf(TableScan.class);
        assertThat(matched.getRowType().getFieldNames()).containsExactly("id", "tenant", "score");
        assertThat(value(matched.getCondition(), matched.getInput(), 1L, 1L, 10L)).isEqualTo(false);
        assertThat(value(matched.getCondition(), matched.getInput(), 2L, 2L, 20L)).isEqualTo(false);
        assertThat(value(matched.getCondition(), matched.getInput(), 3L, 1L, 30L)).isEqualTo(true);
        var masked = (LogicalFilter) lowered("DELETE FROM target_rows WHERE score > 0", false, true, true);
        assertThat(value(masked.getCondition(), masked.getInput(), 3L, 1L, 30L)).isEqualTo(false);
        assertThat(lowered("DELETE FROM target_rows", false, false, true)).isInstanceOf(TableScan.class);
    }

    @Test
    void deletePredicatePreservesRowsOutsidePolicy() {
        LogicalFilter survivors = (LogicalFilter) lowered("DELETE FROM target_rows WHERE id > 1", true, false);

        assertThat(survivors.getInput()).isInstanceOf(TableScan.class);
        assertThat(value(survivors.getCondition(), survivors.getInput(), 1L, 1L, 10L)).isEqualTo(true);
        assertThat(value(survivors.getCondition(), survivors.getInput(), 2L, 2L, 20L)).isEqualTo(true);
        assertThat(value(survivors.getCondition(), survivors.getInput(), 3L, 1L, 30L)).isEqualTo(false);
    }

    @Test
    void deleteWithoutPredicateOnlyDeletesPolicyVisibleRows() {
        LogicalFilter survivors = (LogicalFilter) lowered("DELETE FROM target_rows", true, false);

        assertThat(survivors.getInput()).isInstanceOf(TableScan.class);
        assertThat(value(survivors.getCondition(), survivors.getInput(), 1L, 1L, 10L)).isEqualTo(false);
        assertThat(value(survivors.getCondition(), survivors.getInput(), 2L, 2L, 20L)).isEqualTo(true);
    }

    @Test
    void unknownPredicateAndUnknownRowPolicyRetainPhysicalRows() {
        LogicalFilter predicate = (LogicalFilter) lowered("DELETE FROM target_rows WHERE score > 0", false, false);
        LogicalFilter policy = (LogicalFilter) lowered("DELETE FROM target_rows", true, false);

        assertThat(value(predicate.getCondition(), predicate.getInput(), 1L, 1L, null)).isEqualTo(true);
        assertThat(value(policy.getCondition(), policy.getInput(), 2L, null, 20L)).isEqualTo(true);
    }

    @Test
    void updateUnknownPredicateRetainsOriginalNullValue() {
        LogicalProject result = (LogicalProject) lowered(
                "UPDATE target_rows SET score = 1 WHERE score > 0", false, false);

        assertThat(value(result.getProjects().get(2), result.getInput(), 1L, 1L, null))
                .isEqualTo(org.apache.calcite.rel.metadata.NullSentinel.INSTANCE);
    }

    @Test
    void unrestrictedDeleteWithoutPredicateProducesNoSurvivors() {
        LogicalFilter survivors = (LogicalFilter) lowered("DELETE FROM target_rows", false, false);

        assertThat(value(survivors.getCondition(), survivors.getInput(), 1L, 2L, 10L)).isEqualTo(false);
    }

    @Test
    void updatePreservesUnauthorizedRowsAndUnmaskedOriginalColumns() {
        LogicalProject result = (LogicalProject) lowered(
                "UPDATE target_rows SET score = score + 1 WHERE id > 1", true, true);

        assertThat(result.getInput()).isInstanceOf(TableScan.class);
        assertThat(value(result.getProjects().get(2), result.getInput(), 2L, 2L, 20L)).isEqualTo(20L);
        assertThat(value(result.getProjects().get(2), result.getInput(), 3L, 1L, 30L))
                .isEqualByComparingTo(java.math.BigDecimal.ONE);
    }

    @Test
    void deletePredicateReadsMaskedValuesWithoutOverwritingSurvivorValues() {
        LogicalFilter result = (LogicalFilter) lowered("DELETE FROM target_rows WHERE score > 0", false, true);

        assertThat(result.getInput()).isInstanceOf(TableScan.class);
        assertThat(value(result.getCondition(), result.getInput(), 1L, 1L, 30L)).isEqualTo(true);
    }

    @Test
    void maskedConjunctiveDeleteAndRowPolicyKeepCalciteFilterFlat() {
        LogicalFilter result = (LogicalFilter) lowered(
                "DELETE FROM target_rows WHERE score = 0 AND id > 0", true, true);

        assertThat(RexUtil.isFlat(result.getCondition())).isTrue();
    }

    @Test
    void updateAssignmentsFollowSqlOrderNotTableOrder() {
        LogicalProject result = (LogicalProject) lowered(
                "UPDATE target_rows SET score = 40, tenant = 7 WHERE id = 1", false, false);

        assertThat(value(result.getProjects().get(1), result.getInput(), 1L, 1L, 10L))
                .isEqualByComparingTo(java.math.BigDecimal.valueOf(7));
        assertThat(value(result.getProjects().get(2), result.getInput(), 1L, 1L, 10L))
                .isEqualByComparingTo(java.math.BigDecimal.valueOf(40));
    }

    @Test
    void maskedEqualityDoesNotSubstituteOriginalValuesWithPredicateConstants() {
        LogicalProject result = (LogicalProject) lowered(
                "UPDATE target_rows SET tenant = 7 WHERE score = 0", true, true);

        assertThat(result.getInput()).isInstanceOf(TableScan.class);
        assertThat(value(result.getProjects().get(2), result.getInput(), 1L, 1L, 30L)).isEqualTo(30L);
        assertThat(value(result.getProjects().get(2), result.getInput(), 2L, 2L, 20L)).isEqualTo(20L);
        assertThat(value(result.getProjects().get(1), result.getInput(), 1L, 1L, 30L))
                .isEqualByComparingTo(java.math.BigDecimal.valueOf(7));
        assertThat(value(result.getProjects().get(1), result.getInput(), 2L, 2L, 20L)).isEqualTo(2L);
    }

    @Test
    void mergePolicyRestrictsMatchesInsteadOfRemovingTargetRows() {
        LogicalTableModify modify = protectedPlan(
                "MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                        + "WHEN MATCHED THEN UPDATE SET score = s.score", true, true);
        LogicalJoin join = (LogicalJoin) ((LogicalProject) modify.getInput()).getInput();

        assertThat(join.getRight()).isInstanceOf(TableScan.class);
        assertThat(join.getCondition().getKind()).isEqualTo(SqlKind.AND);
        assertThat(join.getLeft().explain()).contains("LogicalProject");
        assertThat(new SubstraitPlanSerializer().serialize(new SubstraitConverter().convert(modify))).isNotEmpty();
    }

    @Test
    void maskedConjunctiveMergeAndRowPolicyKeepCalciteJoinFlat() {
        LogicalTableModify modify = protectedPlan(
                "MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                        + "WHEN MATCHED AND t.score = 0 AND t.id > 1 THEN UPDATE SET score = s.score",
                true, true);
        LogicalJoin join = (LogicalJoin) ((LogicalProject) modify.getInput()).getInput();

        assertThat(RexUtil.isFlat(join.getCondition())).isTrue();
        assertThat(join.getCondition().toString()).contains(">");
        assertThat(value(join.getCondition(), join, 1L, 1L, 99L, 1L, 1L, 11L))
                .isEqualTo(false);
        assertThat(value(join.getCondition(), join, 3L, 1L, 99L, 3L, 1L, 33L))
                .isEqualTo(true);
        assertThat(value(join.getCondition(), join, 3L, 1L, 99L, 3L, 2L, 33L))
                .isEqualTo(false);
    }

    @Test
    void conditionalMatchedUpdateWithInsertFailsBeforeLowering() {
        assertThatThrownBy(() -> protectedPlan(
                "MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                        + "WHEN MATCHED AND t.id > 1 THEN UPDATE SET score = s.score "
                        + "WHEN NOT MATCHED THEN INSERT (id, tenant, score) "
                        + "VALUES (s.id, s.tenant, s.score)", false, false))
                .hasMessageContaining("conditional UPDATE with INSERT");
    }

    private static RelNode lowered(String sql, boolean rowPolicy, boolean mask) {
        return lowered(sql, rowPolicy, mask, false);
    }

    private static RelNode lowered(String sql, boolean rowPolicy, boolean mask, boolean matched) {
        AtomicReference<RelNode> result = new AtomicReference<>();
        new DmlOperationConverter(node -> {
            result.set(node);
            return new SubstraitConverter().convert(node).getRoots().get(0).getInput();
        }, join -> { }).convert(protectedPlan(sql, rowPolicy, mask, matched));
        return result.get();
    }

    private static LogicalTableModify protectedPlan(String sql, boolean rowPolicy, boolean mask) {
        return protectedPlan(sql, rowPolicy, mask, false);
    }

    private static LogicalTableModify protectedPlan(String sql, boolean rowPolicy, boolean mask, boolean matched) {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add("target_rows", matched ? matchedTable() : table());
        schema.add("source_rows", table());
        RelNode plan = new PangrovaPlanner(schema).plan(sql).plan();
        DynamicRbacAccessControl authority = authority(rowPolicy, mask);
        plan = new ColumnMaskApplier(authority).applyColumnMasks(plan, WRITER);
        return (LogicalTableModify) new RowFilterApplier(authority).applyRowFilters(plan, WRITER);
    }

    private static DynamicRbacAccessControl authority(boolean rowPolicy, boolean mask) {
        InMemoryRoleStore roles = new InMemoryRoleStore();
        roles.createRole(Role.of("writers"));
        roles.grantRoleToUser(UserRoleAssignment.of("writer", "writers"));
        InMemoryEnrichedColumnMaskStore masks = new InMemoryEnrichedColumnMaskStore();
        if (mask) {
            for (String table : List.of("target_rows", "source_rows")) {
                masks.saveColumnMask(new ColumnMask(1, "hide_score", "default", "default", table,
                        "score", "0", List.of("writers"), List.of(), true, null));
            }
        }
        List<RowPolicy> policies = rowPolicy ? List.of(new RowPolicy(1, "tenant_rows", "default", "default",
                "target_rows", "tenant = 1", List.of("writers"), true, 1, null)) : List.of();
        return new DynamicRbacAccessControl(new StaticGrantStore(List.of()), roles,
                new RowLevelSecurityFilter(new ImmutablePolicies(policies)), new ColumnMaskingProcessor(masks));
    }

    private record StableVersion(long number) implements ConnectorTableHandle {
        @Override public boolean supportsStableRowTake() { return true; }
        @Override public boolean requiresStableRowIdentity() { return true; }
        @Override public boolean supportsStableRowUpdate() { return true; }
    }

    private static org.pangrova.planner.analysis.SqlCompiler stableCompiler() {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("target_rows", selectedTable(new StableVersion(1)));
        schema.add("source_rows", table());
        return new org.pangrova.planner.analysis.SqlCompiler(new PangrovaPlanner(schema),
                new SubstraitConverter(), new SubstraitPlanSerializer());
    }

    @Test
    void stableUpdateKeepsOnlyAuthorizedMatchesAndOriginalIdsAcrossTheGather() {
        var compiler = stableCompiler();
        var sql = "UPDATE target_rows SET score = id, id = score WHERE id > 1";
        var access = authority(true, false);
        var compiled = compiler.compileStatementToPlannedQuery(compiler.parseToAst(sql))
                .applyColumnMasks(new ColumnMaskApplier(access), WRITER)
                .applyRowFilters(new RowFilterApplier(access), WRITER);
        assertThat(compiled.usesStableRowUpdate()).isTrue();
        compiled.requireCurrentStableRowUpdateTarget(new StableVersion(1));
        assertThatThrownBy(() -> compiled.requireCurrentStableRowUpdateTarget(new StableVersion(2)))
                .isInstanceOf(IllegalStateException.class);
        var rows = (LogicalProject) StableRowMutation.input((LogicalTableModify) compiled.plan());
        var filter = (LogicalFilter) rows.getInput();
        assertThat(value(filter.getCondition(), filter.getInput(), 1L, 1L, 5L, 72L)).isEqualTo(false);
        assertThat(value(filter.getCondition(), filter.getInput(), 3L, 2L, 5L, 73L)).isEqualTo(false);
        assertThat(value(filter.getCondition(), filter.getInput(), 3L, 1L, 5L, 74L)).isEqualTo(true);
        assertThat(rows.getProjects().stream().map(expr -> value(expr, filter, 3L, 1L, 5L, 74L)).toList())
                .containsExactly(5L, 1L, 3L, 74L);
        var identity = rows.getRowType().getFieldList().get(3);
        assertThat(identity.getName()).isEqualTo("$pangrova$stable_row_id");
        assertThat(identity.getType().getSqlTypeName()).isEqualTo(SqlTypeName.BIGINT);
        assertThat(identity.getType().isNullable()).isFalse();
        assertThat(compiled.observeWriteInput(compiler).serialized().planBytes()).isNotEmpty();
        var graph = compiled.withIsolatedWriteInputs().fragmentForCluster(12);
        assertThat(graph.transfers()).hasSize(1);
        assertThat(graph.stages()).hasSize(2).allSatisfy(stage -> {
            var bytes = stage.fragment().toSubstraitBytes(compiler);
            var root = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(bytes)
                    .getRelations(0).getRoot();
            assertThat(root.getNamesList()).containsExactly("id", "tenant", "score", "$pangrova$stable_row_id");
            if (stage.taskType().equals("OUTPUT")) {
                assertThat(stage.parallelism()).isOne();
                assertThat(stage.fragment().relNode().explain()).doesNotContain("TableScan");
            } else {
                assertThat(stage.fragment().relNode().explain()).contains("LogicalFilter", "TableScan");
                assertThat(stage.fragment().splitSources()).singleElement().satisfies(source -> {
                    assertThat(source.tableColumns()).containsExactly("id", "tenant", "score");
                    assertThat(source.readBinding().orElseThrow().handle()).isEqualTo(new StableVersion(1));
                });
            }
        });
    }

    @Test
    void stableIdentityIsNotVisibleToSqlOrToMaskedExpressions() {
        var compiler = stableCompiler();
        var read = compiler.compileStatementToPlannedQuery(compiler.parseToAst("SELECT * FROM target_rows"));
        assertThat(read.queryOutputColumns()).containsExactly("id", "tenant", "score");
        assertThatThrownBy(() -> compiler.compileStatementToPlannedQuery(
                compiler.parseToAst("SELECT \"$pangrova$stable_row_id\" FROM target_rows")))
                .isInstanceOf(RuntimeException.class);
        var access = authority(false, true);
        var update = compiler.compileStatementToPlannedQuery(compiler.parseToAst(
                        "UPDATE target_rows SET score = score WHERE score > 0"))
                .applyColumnMasks(new ColumnMaskApplier(access), WRITER)
                .applyRowFilters(new RowFilterApplier(access), WRITER);
        var rows = (LogicalProject) StableRowMutation.input((LogicalTableModify) update.plan());
        var filter = (LogicalFilter) rows.getInput();
        assertThat(value(filter.getCondition(), filter.getInput(), 5L, 1L, 77L, 90L)).isEqualTo(false);
        assertThat(value(rows.getProjects().get(3), filter, 5L, 1L, 77L, 90L)).isEqualTo(90L);
    }

    @Test
    void stableWriterRejectsInsertOnlyMergeAndMissingSetValues() {
        var compiler = stableCompiler();
        var insert = compiler.compileStatementToPlannedQuery(compiler.parseToAst(
                "MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                        + "WHEN NOT MATCHED THEN INSERT (id, tenant, score) VALUES (s.id, s.tenant, s.score)"));
        assertThat(insert.usesStableRowUpdate()).isFalse();
        assertThatThrownBy(() -> StableRowMutation.input((LogicalTableModify) insert.plan()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("distinct declared target columns");

        var update = (LogicalTableModify) compiler.compileStatementToPlannedQuery(
                compiler.parseToAst("UPDATE target_rows SET score = tenant")).plan();
        var project = (LogicalProject) update.getInput();
        var missingValues = update.copy(update.getTraitSet(), List.of(project.getInput()));
        assertThatThrownBy(() -> StableRowMutation.input(missingValues))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("complete protected SET projection");
    }

    @Test
    void stableUpdateRequiresAnExactSnapshotAndUsesTheOriginalUnfilteredScan() {
        var compiler = stableCompiler();
        var statement = compiler.parseToAst("UPDATE target_rows SET score = tenant");
        var update = compiler.compileStatementToPlannedQuery(statement);
        var rows = (LogicalProject) StableRowMutation.input((LogicalTableModify) update.plan());
        assertThat(rows.getInput()).isInstanceOf(TableScan.class);
        assertThat(rows.getProjects().stream().map(expr -> value(expr, rows.getInput(), 5L, 2L, 1L, 83L)).toList())
                .containsExactly(5L, 2L, 2L, 83L);

        var schema = CalciteSchema.createRootSchema(false);
        schema.add("target_rows", selectedTable(new ConnectorTableHandle() {
            @Override public boolean supportsStableRowUpdate() { return true; }
        }));
        var unversioned = new org.pangrova.planner.analysis.SqlCompiler(new PangrovaPlanner(schema),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        var unproven = unversioned.compileStatementToPlannedQuery(statement);
        assertThatThrownBy(() -> unproven.fragmentForCluster(2)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exact target snapshot");
    }

    @Test
    void repeatedMergeBranchesRequireTheSameRowsAcrossIndependentExchanges() {
        var compiler = stableCompiler();
        String suffix = " s ON t.id = s.id WHEN MATCHED THEN UPDATE SET score = s.score";
        String insert = " WHEN NOT MATCHED THEN INSERT (id, tenant, score) VALUES (s.id, s.tenant, s.score)";
        for (String source : List.of("SELECT * FROM source_rows LIMIT 1",
                "SELECT * FROM source_rows ORDER BY tenant LIMIT 1",
                "SELECT * FROM source_rows OFFSET 1",
                "SELECT id, tenant, ROW_NUMBER() OVER (ORDER BY tenant) AS score FROM source_rows")) {
            String sql = "MERGE INTO target_rows t USING (" + source + ")" + suffix + insert;
            var statement = (org.pangrova.parser.api.ast.statement.dml.MergeStatement) compiler.parseToAst(sql);
            var plan = compiler.compileStatementToPlannedQuery(statement);
            assertThatThrownBy(() -> plan.withOriginalMergeActions(statement)).as(source)
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("stable protected source");
        }
        String once = "MERGE INTO target_rows t USING (SELECT * FROM source_rows LIMIT 1)" + suffix;
        var statement = (org.pangrova.parser.api.ast.statement.dml.MergeStatement) compiler.parseToAst(once);
        var plan = compiler.compileStatementToPlannedQuery(statement).withOriginalMergeActions(statement);
        assertThat(plan.observeWriteInput(compiler).serialized().planBytes()).isNotEmpty();
    }

    @Test
    void repeatedMergePermitsStableAggregatesAndSingleBranchKeepsItsOriginalShape() {
        var compiler = stableCompiler();
        String suffix = " WHEN NOT MATCHED THEN INSERT (id, tenant, score) VALUES (s.id, s.tenant, s.score)";
        String repeated = "MERGE INTO target_rows t USING (SELECT id, tenant, MAX(score) AS score "
                + "FROM source_rows GROUP BY id, tenant) s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET score = s.score" + suffix;
        var both = (org.pangrova.parser.api.ast.statement.dml.MergeStatement) compiler.parseToAst(repeated);
        var plan = compiler.compileStatementToPlannedQuery(both).withOriginalMergeActions(both);
        assertThat(plan.observeWriteInput(compiler).serialized().planBytes()).isNotEmpty();

        String single = "MERGE INTO target_rows t USING (SELECT * FROM source_rows LIMIT 1) s ON t.id = s.id" + suffix;
        var once = (org.pangrova.parser.api.ast.statement.dml.MergeStatement) compiler.parseToAst(single);
        var original = compiler.compileStatementToPlannedQuery(once);
        assertThat(original.withOriginalMergeActions(once)).isSameAs(original);
        assertThat(OriginalMergeAction.selected((LogicalTableModify) original.plan()))
                .isEqualTo(OriginalMergeAction.NONE);
    }

    @Test
    void orderedKeyRelocationAlsoRepeatsItsInputWithoutAnInsertClause() {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add("target_rows", matchedTable());
        schema.add("source_rows", table());
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(new PangrovaPlanner(schema),
                new SubstraitConverter(), new SubstraitPlanSerializer());
        String sql = "MERGE INTO target_rows t USING (SELECT * FROM source_rows LIMIT 1) s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET id = s.tenant";
        var statement = (org.pangrova.parser.api.ast.statement.dml.MergeStatement) compiler.parseToAst(sql);
        var plan = compiler.compileStatementToPlannedQuery(statement);
        assertThatThrownBy(() -> plan.withOriginalMergeActions(statement))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("stable protected source");
    }

    @Test
    void mergeCannotSilentlyReplaceTableSampleWithEverySourceRow() {
        var compiler = stableCompiler();
        for (String source : List.of("source_rows TABLESAMPLE BERNOULLI (10)",
                "(SELECT * FROM source_rows TABLESAMPLE SYSTEM (20) REPEATABLE (7))")) {
            String sql = "MERGE INTO target_rows t USING " + source + " s ON t.id = s.id "
                    + "WHEN MATCHED THEN UPDATE SET score = s.score";
            var statement = compiler.parseToAst(sql);
            assertThatThrownBy(() -> compiler.compileStatementToPlannedQuery(statement))
                    .hasMessageContaining("TABLESAMPLE");
        }
    }

    @Test
    void mergeInsertReadsDerivedSourceValuesExactlyOnce() {
        for (boolean update : List.of(false, true)) {
            String merge = "MERGE INTO target_rows t USING (SELECT id + 100 AS id, score AS tenant, tenant AS score "
                    + "FROM source_rows) s ON t.id = s.id "
                    + (update ? "WHEN MATCHED THEN UPDATE SET score = s.score " : "")
                    + "WHEN NOT MATCHED THEN INSERT ";
            for (String clause : List.of("(id, tenant, score) VALUES (s.id, s.tenant, s.score)",
                    "(score, id, tenant) VALUES (s.score, s.id, s.tenant)")) {
                var project = (LogicalProject) protectedPlan(merge + clause, false, false).getInput();
                var join = (LogicalJoin) project.getInput();
                assertThat(value(project.getProjects().get(0), join, 120L, 99L, 42L)).isEqualTo(120L);
                assertThat(value(project.getProjects().get(1), join, 120L, 99L, 42L)).isEqualTo(99L);
                assertThat(value(project.getProjects().get(2), join, 120L, 99L, 42L)).isEqualTo(42L);
            }
            var expression = (LogicalProject) protectedPlan(merge + "(id, tenant, score) "
                    + "VALUES (s.id + 1, s.tenant, s.score)", false, false).getInput();
            assertThat(value(expression.getProjects().get(0), expression.getInput(), 120L, 99L, 42L))
                    .isEqualByComparingTo(java.math.BigDecimal.valueOf(121));
        }
    }

    @Test
    void mergeInsertMapsNestedSourceAliasesBeforeFillingColumnDefaults() {
        for (String source : List.of(
                "SELECT score, tenant, id FROM (SELECT id + 100 AS id, score, tenant FROM source_rows) q",
                "SELECT MAX(score) AS score, MIN(tenant) AS tenant, id + 100 AS id FROM source_rows GROUP BY id")) {
            var project = (LogicalProject) protectedPlan("MERGE INTO target_rows t USING (" + source
                    + ") s ON t.id = s.id WHEN MATCHED THEN UPDATE SET score = s.score "
                    + "WHEN NOT MATCHED THEN INSERT (score, id) VALUES (s.score, s.id)", false, false).getInput();
            var join = (LogicalJoin) project.getInput();
            assertThat(join.getLeft().getRowType().getFieldNames()).containsExactly("score", "tenant", "id");
            assertThat(value(project.getProjects().get(0), join, 42L, 99L, 120L)).isEqualTo(120L);
            assertThat(RexUtil.isNullLiteral(project.getProjects().get(1), true)).isTrue();
            assertThat(value(project.getProjects().get(2), join, 42L, 99L, 120L)).isEqualTo(42L);
        }
    }

    @Test
    void stableTakeRetainsMasksAndFiltersBelowAnOrderedDuplicatePreservingJoin() {
        var compiler = stableCompiler();
        var access = authority(true, true);
        var protectedPlan = compiler.compileForPolicyApplication("SELECT score, id FROM target_rows").toPlannedQuery()
                .applyColumnMasks(new ColumnMaskApplier(access), WRITER)
                .applyRowFilters(new RowFilterApplier(access), WRITER);
        var base = compiler.optimizeProtectedQuery(protectedPlan, false);
        var selected = base.withStableTake(List.of(3L, 0L, 3L, Long.MAX_VALUE), 1, "pos");
        assertThat(selected.queryOutputColumns()).containsExactly("score", "id", "pos");
        assertThat(selected.splitSources()).singleElement().satisfies(scan -> {
            assertThat(scan.stableRowId()).isTrue();
            assertThat(scan.tableColumns()).doesNotContain("$pangrova$stable_row_id");
        });
        var sorted = (org.apache.calcite.rel.logical.LogicalSort) selected.plan();
        assertThat(sorted.getCollation().getKeys()).containsExactly(2);
        var projected = (LogicalProject) sorted.getInput();
        var join = (LogicalJoin) projected.getInput();
        assertThat(join.getLeft().explain()).contains("LogicalFilter", "CAST(0:BIGINT)", "$pangrova$stable_row_id");
        var requests = (org.apache.calcite.rel.logical.LogicalValues) join.getRight();
        assertThat(requests.getTuples()).extracting(row -> row.get(0).getValueAs(Long.class))
                .containsExactly(3L, 0L, 3L, Long.MAX_VALUE);
        assertThat(requests.getTuples()).extracting(row -> row.get(1).getValueAs(Long.class))
                .containsExactly(1L, 2L, 3L, 4L);
        assertThat(selected.fragmentForCluster(2).stages()).allSatisfy(stage ->
                assertThat(stage.fragment().toSubstraitBytes(compiler)).isNotEmpty());
        assertThatThrownBy(() -> base.withStableTake(List.of(0L), 2, "pos")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> base.withStableTake(List.of(-1L), 1, "pos")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> base.withStableTake(List.of(1L), 1, "ID")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> base.withStableTake(List.of(), 1, "pos")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> base.withStableTake(java.util.Collections.nCopies(4097, 0L), 1, "pos"))
                .isInstanceOf(IllegalArgumentException.class);
        var foreign = compiler.compileForPolicyApplication("SELECT id FROM source_rows").toPlannedQuery();
        assertThatThrownBy(() -> foreign.withStableTake(List.of(1L), 1, "pos"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void stableMergeChecksSingleMatchAndOrdersUnmatchedInsertsAfterUpdates() {
        for (boolean insert : List.of(false, true)) {
            var compiler = stableCompiler();
            String sql = "MERGE INTO target_rows t USING source_rows s ON t.id = s.id "
                    + "WHEN MATCHED THEN UPDATE SET score = s.score"
                    + (insert ? " WHEN NOT MATCHED THEN INSERT (id, tenant, score) VALUES (s.id, s.tenant, s.score)"
                            : "");
            var statement = (org.pangrova.parser.api.ast.statement.dml.MergeStatement) compiler.parseToAst(sql);
            var access = authority(true, false);
            var compiled = compiler.compileStatementToPlannedQuery(statement)
                    .applyColumnMasks(new ColumnMaskApplier(access), WRITER)
                    .applyRowFilters(new RowFilterApplier(access), WRITER)
                    .withOriginalMergeActions(statement);
            assertThat(compiled.usesStableRowUpdate()).isTrue();
            assertThat(compiled.observeWriteInput(compiler).serialized().planBytes()).isNotEmpty();
            var graph = compiled.withIsolatedWriteInputs().fragmentForCluster(12);
            assertThat(graph.transfers()).hasSize(insert ? 4 : 2);
            assertThat(graph.stages()).allSatisfy(stage -> {
                var root = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(
                        stage.fragment().toSubstraitBytes(compiler)).getRelations(0).getRoot();
                if (!stage.taskType().equals("OUTPUT")) return;
                assertThat(stage.parallelism()).isOne();
                assertThat(root.getNamesList()).containsExactly("id", "tenant", "score", "$pangrova$stable_row_id");
                var tree = org.pangrova.protocol.substrait.SubstraitRelationLayout.describeTree(root.getInput());
                assertThat(tree.relations()).filteredOn(rel -> rel.hasJoin() && rel.getJoin().getType()
                        == io.substrait.proto.JoinRel.JoinType.JOIN_TYPE_LEFT_SINGLE).hasSize(1);
                assertThat(tree.relations()).filteredOn(rel -> rel.hasSort()).hasSize(insert ? 1 : 0);
                if (insert) {
                    var sort = root.getInput().getSort().getSorts(0);
                    assertThat(sort.getDirection().name()).isEqualTo("SORT_DIRECTION_ASC_NULLS_LAST");
                    assertThat(sort.getExpr().getSelection().getDirectReference().getStructField().getField())
                            .isEqualTo(3);
                    assertThat(tree.relations()).filteredOn(rel -> rel.hasJoin()
                            && rel.getJoin().getType()
                            == io.substrait.proto.JoinRel.JoinType.JOIN_TYPE_LEFT_ANTI).hasSize(1);
                }
                assertThat(stage.fragment().relNode().explain()).doesNotContain("TableScan");
            });
        }
    }

    private static AbstractTable matchedTable() {
        return selectedTable(new ConnectorTableHandle() {
            @Override public DeleteMutationMode plannedDeleteMode() { return DeleteMutationMode.MATCHED_ROWS; }
            @Override public MergeMutationMode mergeMutationMode() { return MergeMutationMode.ORDERED_ACTIONS; }
            @Override public List<String> mutationKeyColumns() { return List.of("id"); }
        });
    }

    private static AbstractTable selectedTable(ConnectorTableHandle handle) {
        return selectedTable(handle, false);
    }

    private static AbstractTable selectedTable(ConnectorTableHandle handle, boolean empty) {
        var columns = List.of("id", "tenant", "score");
        var metadata = new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata(
                new org.pangrova.connector.api.metadata.table.SchemaTableName("default", "target_rows"), columns,
                columns.stream().map(name -> new org.pangrova.connector.api.metadata.table.ConnectorTableMetadata
                        .Column(name, org.pangrova.types.enums.PangrovaType.BIGINT)).toList(), Map.of());
        var read = new org.pangrova.connector.api.metadata.table.ConnectorReadSelection(handle,
                new org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata(metadata,
                        org.pangrova.connector.api.enums.TableDeclarationEvidence.EXACT),
                empty ? new org.pangrova.connector.api.metadata.table.TableStatistics(0, 0)
                        : org.pangrova.connector.api.metadata.table.TableStatistics.UNKNOWN,
                empty ? org.pangrova.connector.api.enums.ReadSnapshotState.EMPTY
                        : handle instanceof StableVersion ? org.pangrova.connector.api.enums.ReadSnapshotState.SNAPSHOT
                        : org.pangrova.connector.api.enums.ReadSnapshotState.UNVERSIONED,
                handle instanceof StableVersion version ? java.util.OptionalLong.of(version.number())
                        : java.util.OptionalLong.empty(),
                empty ? "empty-target" : handle instanceof StableVersion ? "stable-target" : "",
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        return org.pangrova.planner.metadata.catalog.MetadataResolvedTable.fromReadBinding(() -> read);
    }

    private static AbstractTable table() {
        return new AbstractTable() {
            @Override
            public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT).nullable(true)
                        .add("tenant", SqlTypeName.BIGINT).nullable(true)
                        .add("score", SqlTypeName.BIGINT).nullable(true).build();
            }
        };
    }

    @SuppressWarnings("rawtypes")
    private static Comparable value(RexNode expression, RelNode input, Long... row) {
        Map<RexNode, Comparable> bindings = new HashMap<>();
        for (int i = 0; i < row.length; i++) {
            bindings.put(new RexInputRef(i, input.getRowType().getFieldList().get(i).getType()),
                    row[i] == null ? org.apache.calcite.rel.metadata.NullSentinel.INSTANCE : row[i]);
        }
        return RexInterpreter.evaluate(expression, bindings);
    }

    private record ImmutablePolicies(List<RowPolicy> policies) implements RowPolicyStore {
        @Override
        public List<RowPolicy> getPolicies(String catalog, String schema, String table) {
            return policies.stream().filter(policy -> policy.catalogName().equals(catalog)
                    && policy.schemaName().equals(schema) && policy.tableName().equals(table)).toList();
        }

        @Override
        public void savePolicy(RowPolicy policy) {
            throw new UnsupportedOperationException("Immutable test policy catalog");
        }

        @Override
        public void deletePolicy(long id) {
            throw new UnsupportedOperationException("Immutable test policy catalog");
        }
    }
}
