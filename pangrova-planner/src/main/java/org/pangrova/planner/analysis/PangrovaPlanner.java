package org.pangrova.planner.analysis;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.parser.syntax.TimeTravelSqlClauses.Analysis;
import org.pangrova.planner.api.exception.PlannerException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.planner.cost.CostModelConfig;
import org.pangrova.planner.cost.IndexCostFactor;
import org.pangrova.planner.type.PlannerTypeFactory;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.sql.SqlInsert;
import org.apache.calcite.sql.SqlMerge;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.pangrova.planner.rewrite.DynamicTableAstRewriter;
import org.pangrova.planner.rewrite.DynamicTableSqlRewriter;
import org.pangrova.planner.rewrite.RecursiveCteExpander;
import org.pangrova.planner.sqlnode.PangrovaParserFactory;
import org.pangrova.planner.validation.PangrovaSqlOperatorTable;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.sql2rel.StandardConvertletTable;

import java.util.List;
import java.util.Map;

import org.pangrova.planner.cost.StatisticsBasedCostEstimator;
import org.pangrova.planner.optimization.CascadesCboPass;
import org.pangrova.planner.optimization.HepOptimizationPass;
import org.pangrova.planner.optimization.MaterializedViewRewritePass;
import org.pangrova.planner.optimization.OptimizationContext;
import org.pangrova.planner.statistics.StatisticsCollector;

/**
 * Calcite-based query planner: parse → validate → convert → optimize → RelNode.
 * Phase 0 uses HepPlanner with basic RBO rules (constant folding).
 * Thread-safe: creates fresh validator/cluster per plan() call since Calcite
 * SqlValidator and VolcanoPlanner are stateful and not thread-safe.
 */
public final class PangrovaPlanner {

    private final PangrovaParserFactory parserFactory;
    private final RecursiveCteExpander recursiveCteExpander;
    private final RelDataTypeFactory typeFactory;
    private final CalciteCatalogReader catalogReader;
    private final java.util.concurrent.atomic.AtomicLong constantFoldedTotal =
            new java.util.concurrent.atomic.AtomicLong();
    private final PangrovaSqlOperatorTable operatorTable = new PangrovaSqlOperatorTable();

    // Optional advanced feature integrations (null when not wired)
    private final StatisticsCollector statisticsCollector;
    private final StatisticsBasedCostEstimator costEstimator;
    private final CostModelConfig costModelConfig;
    private final boolean cboEnabled;

    // Post-optimization: MV rewrite + DPP analysis
    private final MaterializedViewRewritePass materializedViewRewritePass;

    // Pre-parse Dynamic Table planning support (SQL rewrite + merge-on-read hints)
    private final DynamicTablePlanRewriter dynamicTablePlanningSupport;

    // Cross-catalog metadata version pinning (null when not wired)
    private final CrossCatalogVersionPinner versionPinner;

    // Pluggable optimization pipeline runner
    private final PlanOptimizationRunner optimizationRunner;

    public PangrovaPlanner() {
        this(CalciteSchema.createRootSchema(false));
    }

    /**
     * Creates a planner with a custom root schema for table resolution.
     * Used when MetadataService provides catalog schemas to Calcite.
     */
    public PangrovaPlanner(CalciteSchema rootSchema) {
        this(rootSchema, List.of(""));
    }

    /**
     * Creates a planner with a custom root schema and default schema path.
     * The defaultSchemaPath controls how Calcite resolves unqualified table names.
     * Example: ["iceberg_catalog", "default"] resolves "lineitem" to "iceberg_catalog.default.lineitem".
     */
    public PangrovaPlanner(CalciteSchema rootSchema, List<String> defaultSchemaPath) {
        this(rootSchema, defaultSchemaPath, PlannerContext.NONE);
    }

    /**
     * Full constructor with optional advanced features via {@link PlannerContext}.
     * Null fields in dependencies disable the corresponding feature.
     */
    public PangrovaPlanner(CalciteSchema rootSchema, List<String> defaultSchemaPath,
                         PlannerContext deps) {
        this.parserFactory = new PangrovaParserFactory(
                org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder.metadataRelationDeclarations(rootSchema,
                        List.copyOf(defaultSchemaPath)));
        this.recursiveCteExpander = new RecursiveCteExpander(this.parserFactory);
        this.typeFactory = new PlannerTypeFactory();
        this.catalogReader = PlannerComponentFactory.buildCatalogReader(
                typeFactory, rootSchema, defaultSchemaPath);
        var hepProgram = PlannerComponentFactory.buildHepProgram();
        this.statisticsCollector = deps.statisticsCollector();
        IndexCostFactor indexCostFactor = deps.indexAvailabilityProvider() != null
                ? new IndexCostFactor(deps.indexAvailabilityProvider()) : null;
        this.costEstimator = deps.statisticsCollector() != null
                ? new StatisticsBasedCostEstimator(deps.statisticsCollector(),
                        deps.indexStatisticsProvider(), indexCostFactor)
                : null;
        var mvCatalog = deps.materializedViewCatalog();
        this.materializedViewRewritePass = new MaterializedViewRewritePass(
                mvCatalog == null ? null : new org.pangrova.planner.mv.CalciteMaterializedViewRewriter(
                        mvCatalog, this::compileMaterializationDefinition, this::resolveTable,
                        java.time.Instant::now));
        DynamicTableSqlRewriter dynamicTableSqlRewriter = deps.dynamicTableRewriter() != null
                ? new DynamicTableSqlRewriter(this.parserFactory, deps.dynamicTableRewriter())
                : null;
        DynamicTableAstRewriter dynamicTableAstRewriter = deps.dynamicTableRewriter() != null
                ? new DynamicTableAstRewriter(deps.dynamicTableRewriter())
                : null;
        this.dynamicTablePlanningSupport =
                new DynamicTablePlanRewriter(this.parserFactory, dynamicTableSqlRewriter,
                        dynamicTableAstRewriter);
        this.versionPinner = deps.metadataVersionProvider() != null
                ? new CrossCatalogVersionPinner(deps.metadataVersionProvider()) : null;
        // Production supplies CboConfig.DEFAULT through SqlCompilerFactory; this fallback only
        // covers planners built without dependencies. Decorrelation runs through
        // PlannerDecorrelator, which catches Throwable and skips instead of propagating assertions.
        var cboConfig = deps.cboConfig() != null ? deps.cboConfig() : org.pangrova.planner.cost.CboConfig.DISABLED;
        var selectedCostModel = deps.costModelConfig() != null ? deps.costModelConfig() : CostModelConfig.SSD_DEFAULT;
        this.costModelConfig = selectedCostModel;
        this.cboEnabled = cboConfig.enabled();
        var optimizationContext = new OptimizationContext(
                cboConfig, selectedCostModel, this.costEstimator, indexCostFactor);
        this.optimizationRunner = new PlanOptimizationRunner(
                List.of(
                        new HepOptimizationPass(hepProgram),
                        new CascadesCboPass()),
                optimizationContext);
    }

    /**
     * Parse, validate, optimize, and constant-fold SQL into a PlanResult.
     *
     * <p>Dynamic Table names are rewritten to published physical generations
     * before parsing, and eligible materialized views may be substituted after
     * optimization. Returns an immutable result containing the RelNode plan,
     * pre-optimization column names, and runtime filter descriptors.</p>
     */
    public PlanResult plan(String sql) {
        return plan(sql, true);
    }

    /** Plans a materialization definition without recursively rewriting it through another view. */
    public PlanResult planDefinition(String sql) {
        return plan(sql, false);
    }

    private PlanResult plan(String sql, boolean allowMaterializationRewrite) {
        var rewrite = dynamicTablePlanningSupport.rewriteIfWired(sql);
        String rewrittenSql = rewrite.sql();
        dynamicTablePlanningSupport.logCteMaterializationHints(rewrittenSql);
        SqlNode sqlNode = parse(rewrittenSql);
        SqlValidator validator = buildValidator();
        var temporal = TemporalMatchPlanning.capture(sqlNode);
        SqlNode validated = validate(validator, sqlNode);
        RelOptCluster cluster = buildCluster();
        RelNode relNode = convert(validator, cluster, validated, temporal);

        // Pin metadata versions for all catalogs referenced in the query
        Map<String, Long> pinnedVersions = pinMetadataVersions(relNode);

        // Preserve SQL aliases before optimization — HEP rules like
        // PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW replace user-defined aliases
        // (e.g. "next_price", "rnk") with synthetic names ("w0$o0", "$1").
        List<String> preOptColumnNames = List.copyOf(relNode.getRowType().getFieldNames());
        if (containsMutation(relNode)) {
            verifyMetadataVersions(pinnedVersions);
            return new PlanResult(relNode, preOptColumnNames,
                    rewrite.physicalToLogical());
        }
        RelNode optimized = optimizationRunner.optimize(relNode);
        RelNode materializedViewRewritten = allowMaterializationRewrite
                ? materializedViewRewritePass.tryMaterializedViewRewrite(optimized) : optimized;
        recordConstantFold(materializedViewRewritten);

        // Verify metadata versions unchanged after compilation
        verifyMetadataVersions(pinnedVersions);

        return new PlanResult(materializedViewRewritten, preOptColumnNames,
                rewrite.physicalToLogical());
    }

    /** Binds SQL without deriving facts from expressions that security policies may replace. */
    public PlanResult planForPolicyApplication(String sql) {
        var rewrite = dynamicTablePlanningSupport.rewriteIfWired(sql);
        String rewrittenSql = rewrite.sql();
        dynamicTablePlanningSupport.logCteMaterializationHints(rewrittenSql);
        return bindForPolicyApplication(parse(rewrittenSql), rewrite.physicalToLogical());
    }

    /** Binds pre-parsed SQL using the already resolved snapshot selectors. */
    PlanResult planForPolicyApplication(Analysis input) {
        var rewrite = dynamicTablePlanningSupport.rewriteIfWired(input);
        dynamicTablePlanningSupport.logCteMaterializationHints(rewrite.statement());
        var statement = recursiveCteExpander.expand(rewrite.statement());
        return bindForPolicyApplication(parserFactory.convertBoundAstToSqlNode(statement), rewrite.physicalToLogical());
    }

    /** Binds an expanded Native metadata listing without optimizing before authorization. */
    public PlanResult planForPolicyApplication(MetadataTableQuery query) {
        return bindForPolicyApplication(parserFactory.convertAstToSqlNode(query.toAst()), Map.of());
    }

    private PlanResult bindForPolicyApplication(SqlNode sqlNode,
            Map<QualifiedTableName, QualifiedTableName> physicalToLogical) {
        SqlValidator validator = buildValidator();
        var temporal = TemporalMatchPlanning.capture(sqlNode);
        SqlNode validated = validate(validator, sqlNode);
        RelNode relation = convert(validator, buildCluster(), validated, temporal);
        Map<String, Long> pinnedVersions = pinMetadataVersions(relation);
        verifyMetadataVersions(pinnedVersions);
        return new PlanResult(relation, relation.getRowType().getFieldNames(), physicalToLogical);
    }

    /** Optimizes only after authorization and policies; mutations retain their physical target until COW. */
    PlannedQuery optimizeProtectedQuery(PlannedQuery query) {
        return optimizeProtectedQuery(query, false);
    }

    /**
     * Optimizes a query that has already passed authorization and policy application.
     *
     * <p>Materialized view substitution is allowed only when the caller proves the
     * query carries no row filter, column mask, time travel, or explicit snapshot.
     * Mutations never rewrite.</p>
     */
    PlannedQuery optimizeProtectedQuery(PlannedQuery query,
            boolean allowMaterializationRewrite) {
        if (containsMutation(query.plan())) {
            return query;
        }
        RelNode optimized = optimizationRunner.optimize(query.plan());
        if (allowMaterializationRewrite) {
            optimized = materializedViewRewritePass.tryMaterializedViewRewrite(optimized);
        }
        recordConstantFold(optimized);
        return new PlannedQuery(optimized, query.columnNames(),
                query.physicalToLogicalDynamicTables());
    }

    /**
     * Compiles a stored materialization definition in the query cluster without rewrite.
     *
     * <p>The definition runs through the same optimization pipeline as a query so
     * equivalent shapes (for example SUM null-handling expansion) line up with
     * the plan Calcite is asked to substitute. Recursive materialized-view
     * substitution is never applied to a definition.</p>
     */
    private RelNode compileMaterializationDefinition(
            org.apache.calcite.plan.RelOptCluster cluster, String sql) {
        String rewrittenSql = dynamicTablePlanningSupport.rewriteIfWired(sql).sql();
        SqlValidator validator = buildValidator();
        SqlNode sqlNode = parse(rewrittenSql);
        var temporal = TemporalMatchPlanning.capture(sqlNode);
        SqlNode validated = validate(validator, sqlNode);
        return optimizationRunner.optimize(convert(validator, cluster, validated, temporal));
    }

    /** Resolves a physical generation table through the query's catalog reader. */
    private org.apache.calcite.plan.RelOptTable resolveTable(List<String> qualifiedName) {
        return catalogReader.getTable(qualifiedName);
    }

    /**
     * Returns the diagnostic decision of the most recent materialized-view rewrite.
     *
     * @return rewrite decision; disabled before any attempt or without a catalog
     */
    public org.pangrova.planner.mv.MaterializedViewRewriteDecision lastMaterializedViewRewrite() {
        return materializedViewRewritePass.lastDecision();
    }

    /**
     * Parse SQL text into an AST Statement without Calcite conversion.
     * Used to detect DDL/DML statements that bypass the Calcite planner.
     */
    public org.pangrova.parser.api.ast.Statement parseToAst(String sql) {
        return parserFactory.parseToAst(sql);
    }

    /**
     * Compiles a MERGE INTO statement into a RelNode plan.
     *
     * <p>The resulting plan represents:
     * HashJoin(source=build, target=probe) → ConditionalProject
     * (MATCHED UPDATE/DELETE, NOT MATCHED INSERT) → Native task-owned overwrite sink.</p>
     *
     * <p>The actual Substrait conversion and worker dispatch is handled by the
     * caller (PlanExecutionFactory via NativeDmlCompileFunction).</p>
     *
     * @param mergeStmt the parsed MERGE INTO AST node
     * @return plan result containing the compiled RelNode
     */
    public PlanResult compileMerge(org.pangrova.parser.api.ast.statement.dml.MergeStatement mergeStmt) {
        return planFromAst(mergeStmt);
    }

    /**
     * Plans a pre-parsed AST Statement directly, bypassing the SQL text parse step.
     * Converts AST → SqlNode → validate → RelNode → optimize → fold.
     * Eliminates the AST → SQL string → re-parse round-trip for DML statements
     * that are already parsed (DELETE, UPDATE, MERGE dispatched via NativeDmlCompileFunction).
     *
     * @param stmt the parsed AST statement
     * @return plan result containing the optimized RelNode
     */
    public PlanResult planFromAst(org.pangrova.parser.api.ast.Statement stmt) {
        var rewrite = dynamicTablePlanningSupport.rewriteAstIfWired(stmt);
        SqlNode sqlNode = parserFactory.convertAstToSqlNode(rewrite.statement());
        SqlValidator validator = buildValidator();
        var temporal = TemporalMatchPlanning.capture(sqlNode);
        SqlNode validated = validate(validator, sqlNode);
        RelOptCluster cluster = buildCluster();
        RelNode relNode = convert(validator, cluster, validated, temporal);
        Map<String, Long> pinnedVersions = pinMetadataVersions(relNode);
        List<String> preOptColumnNames = List.copyOf(relNode.getRowType().getFieldNames());
        if (containsMutation(relNode)) {
            verifyMetadataVersions(pinnedVersions);
            return new PlanResult(relNode, preOptColumnNames,
                    rewrite.physicalToLogical());
        }
        RelNode optimized = optimizationRunner.optimize(relNode);
        RelNode materializedViewRewritten =
                materializedViewRewritePass.tryMaterializedViewRewrite(optimized);
        recordConstantFold(materializedViewRewritten);
        verifyMetadataVersions(pinnedVersions);
        return new PlanResult(materializedViewRewritten, preOptColumnNames,
                rewrite.physicalToLogical());
    }

    // ---- Cross-catalog metadata version pinning ----

    /**
     * Mutation predicates describe matches, not all physical rows in a replacement write.
     * Relational optimizers can substitute original columns using those predicates or
     * discard nonmatching rows. Preserve the validated mutation until security policies
     * and copy-on-write conversion have established the complete replacement relation.
     */
    private static boolean containsMutation(RelNode node) {
        if (node instanceof org.apache.calcite.rel.core.TableModify) {
            return true;
        }
        return node.getInputs().stream().anyMatch(PangrovaPlanner::containsMutation);
    }

    private Map<String, Long> pinMetadataVersions(RelNode relNode) {
        return versionPinner != null ? versionPinner.pinMetadataVersions(relNode) : Map.of();
    }

    private void verifyMetadataVersions(Map<String, Long> pinnedVersions) {
        if (versionPinner != null) {
            versionPinner.verifyMetadataVersions(pinnedVersions);
        }
    }

    /**
     * Returns true if the given RelNode is a folded constant — a LogicalValues
     * with no inputs, produced by the constant folding step in plan().
     */
    public static boolean isFoldedConstant(RelNode relNode) {
        return PlanShapeChecks.isFoldedConstant(relNode);
    }

    /**
     * Checks whether the plan is a tableless constant expression (no TableScan,
     * TableModify, or Exchange anywhere in the tree).
     */
    public static boolean isTablelessConstant(RelNode node) {
        return PlanShapeChecks.isTablelessConstant(node);
    }

    /**
     * Returns true if the plan is a LIMIT 0 sort (zero rows returned).
     * Used by the coordinator to skip worker dispatch for empty result sets.
     */
    public static boolean isZeroFetchSort(RelNode relNode) {
        return PlanShapeChecks.isZeroFetchSort(relNode);
    }

    /**
     * Returns true if the plan is a MERGE DML operation.
     * Used by the coordinator to skip split-count checks for MERGE.
     */
    public static boolean isMergeOperation(RelNode relNode) {
        return PlanShapeChecks.isMergeOperation(relNode);
    }

    /**
     * Returns true if the plan contains an UNNEST/UNCOLLECT node.
     * The native layer does not support UNNEST; the coordinator handles it locally.
     */
    public static boolean containsUnnest(RelNode node) {
        return PlanShapeChecks.containsUnnest(node);
    }

    /** Counter for constant-folded queries. Exposed for metrics collection. */
    public long getConstantFoldedTotal() {
        return constantFoldedTotal.get();
    }

    private void recordConstantFold(RelNode plan) {
        if (PlanShapeChecks.isFoldedConstant(plan)) {
            constantFoldedTotal.incrementAndGet();
        }
    }

    /** Returns the statistics collector, or null if not wired. Package-private to limit API surface. */
    StatisticsCollector getStatisticsCollector() {
        return statisticsCollector;
    }

    /** Returns the cost estimator, or null if statistics not wired. Package-private. */
    StatisticsBasedCostEstimator getCostEstimator() {
        return costEstimator;
    }

    private SqlNode parse(String sql) {
        try {
            return parserFactory.parseToSqlNode(recursiveCteExpander.expand(sql));
        } catch (org.pangrova.parser.api.exception.ParseException e) {
            throw e;
        } catch (Exception e) {
            throw new PlannerException(
                    PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Parse failed: " + e.getMessage(), e);
        }
    }

    private SqlNode validate(SqlValidator validator, SqlNode sqlNode) {
        try {
            return validator.validate(sqlNode);
        } catch (Exception e) {
            throw new PlannerException(
                    PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Validation failed: " + e.getMessage(), e);
        }
    }

    private RelNode convert(SqlValidator validator, RelOptCluster cluster, SqlNode validated,
            java.util.Optional<org.pangrova.planner.sqlnode.ExplicitTemporalJoin.Arguments> temporal) {
        try {
            SqlToRelConverter converter = new SqlToRelConverter(
                    new PlannerViewExpander(parserFactory, catalogReader, cluster, operatorTable),
                    validator, catalogReader, cluster,
                    StandardConvertletTable.INSTANCE,
                    PlannerViewExpander.converterConfig(validated, temporal.isPresent())) {
                @Override
                protected RelNode convertColumnList(SqlInsert call, RelNode source) {
                    var mapped = super.convertColumnList(call, source);
                    // Calcite's MERGE inlines two INSERT projects. When column mapping is
                    // an identity (or a rename), the builder elides the outer project.
                    // Restore it so a derived USING project is never inlined a second time.
                    if (validated instanceof SqlMerge merge && merge.getInsertCall() == call
                            && source instanceof LogicalProject values && values.getInput() instanceof LogicalProject
                            && mapped instanceof LogicalProject result && result.getInput() == values.getInput()) {
                        var type = mapped.getRowType();
                        return LogicalProject.create(mapped, List.of(), cluster.getRexBuilder().identityProjects(type),
                                type);
                    }
                    return mapped;
                }
            };
            var root = converter.convertQuery(validated, false, true);
            // Calcite keeps ORDER BY expressions in the relational output until RelRoot projects visible fields.
            RelNode rel = SqlKind.QUERY.contains(root.kind) ? root.project() : root.rel;
            rel = TemporalMatchPlanning.bind(rel, temporal);
            rel = PlannerDecorrelator.safeDecorrelate(rel);
            rel = SubqueryRelationalExpansion.expand(rel);
            rel = DerivedQueryExpansion.expand(rel, parserFactory, catalogReader, operatorTable);
            rel = org.pangrova.planner.embedding.GeneratedColumnMutationRewrite.rewrite(
                    rel, validated, operatorTable);
            rel = org.pangrova.planner.embedding.QueryTextVectorRewrite.rewrite(
                    rel, operatorTable);
            return InlineInsertValuesNormalizer.normalize(rel);
        } catch (Exception e) {
            throw new PlannerException(
                    PangrovaErrorCode.PLANNER_OPTIMIZATION_FAILURE,
                    "Conversion failed: " + e.getMessage(), e);
        }
    }

    private SqlValidator buildValidator() {
        return PlannerComponentFactory.buildValidator(operatorTable, catalogReader, typeFactory);
    }

    private RelOptCluster buildCluster() {
        return PlannerComponentFactory.buildCluster(
                typeFactory, costEstimator, costModelConfig, cboEnabled);
    }
}
