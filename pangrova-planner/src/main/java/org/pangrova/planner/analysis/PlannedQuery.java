/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.planner.analysis;

import org.pangrova.planner.substrait.enums.OriginalMergeAction;
import org.pangrova.connector.api.enums.DeleteMutationMode;
import org.pangrova.connector.api.enums.MergeMutationMode;
import org.pangrova.planner.enums.PlannedDmlOperation;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.metadata.PlanTable;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;

import org.pangrova.common.concurrency.NotThreadSafe;
import org.pangrova.planner.api.lineage.ColumnDerivation;
import org.pangrova.planner.lineage.ColumnLineageExtractor;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.planner.stability.PlanHasher;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.identity.UserIdentity;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.core.TableScan;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Opaque result of SQL compilation. Wraps the Calcite {@link RelNode} tree internally
 * and exposes query and stage observations. Coordinator code holds and passes {@code PlannedQuery} without any
 * Calcite imports.
 *
 * <p>Metadata is immutable. The Calcite tree remains query-owned and must not be
 * cached across queries or mutated concurrently. Worker dispatch uses serialized
 * immutable protocol bytes, not this tree.</p>
 */
@NotThreadSafe
public final class PlannedQuery {

    private static final Logger LOG = LoggerFactory.getLogger(PlannedQuery.class);
    private static final ColumnLineageExtractor LINEAGE_EXTRACTOR = new ColumnLineageExtractor();

    private final RelNode plan;
    private final List<String> columnNames;
    private final Map<QualifiedTableName, QualifiedTableName> physicalToLogical;

    PlannedQuery(RelNode plan, List<String> columnNames,
                 Map<QualifiedTableName, QualifiedTableName> physicalToLogical) {
        this.plan = plan;
        this.columnNames = List.copyOf(columnNames);
        this.physicalToLogical = Map.copyOf(physicalToLogical);
    }

    /** Physical generation to logical Dynamic Table authority captured during this query's rewrite. */
    public Map<QualifiedTableName, QualifiedTableName> physicalToLogicalDynamicTables() {
        return Map.copyOf(physicalToLogical);
    }

    /**
     * Returns the internal Calcite RelNode for classes that are already
     * performing deep planner analysis.
     * Do not call from coordinator code that should remain Calcite-free.
     * For split fetching, prefer {@link #splitSources()} instead.
     */
    public RelNode plan() {
        return plan;
    }

    /**
     * Extracts Calcite-free split source descriptors from the plan tree.
     * Used by SplitFetcher to enumerate connector splits without Calcite imports.
     */
    public List<SplitSourceDescriptor> splitSources() {
        return PlanSplitSourceExtractor.extract(plan);
    }

    /**
     * Returns the SQL output names preserved before optimization removes alias projects.
     */
    public List<String> queryOutputColumns() {
        if (columnNames.size() != plan.getRowType().getFieldCount()) {
            throw new IllegalStateException("SQL output names differ from the planned column count");
        }
        return List.copyOf(columnNames);
    }

    /** An eligible single-table predicate scope for index selection. */
    public Optional<ScanPredicates> singleScanPredicates() {
        return PlanSplitSourceExtractor.singleScanPredicates(plan);
    }

    /**
     * Returns SQL type name strings for each output column (e.g., "INT", "VARCHAR").
     * Used by CTAS to derive the destination table schema without importing Calcite.
     */
    public List<String> queryOutputColumnTypeNames() {
        return plan.getRowType().getFieldList().stream()
                .map(f -> mapSqlTypeName(f.getType()))
                .toList();
    }

    private static String mapSqlTypeName(org.apache.calcite.rel.type.RelDataType type) {
        if (type instanceof org.pangrova.planner.type.StorageVectorRelDataType vector) {
            return vector.logicalType().getCanonicalSql();
        }
        org.apache.calcite.sql.type.SqlTypeName sqlType = type.getSqlTypeName();
        return switch (sqlType) {
            case ROW -> new org.pangrova.parser.api.ast.type.DataTypeSpec.StructType(
                    type.getFieldList().stream().map(field -> new org.pangrova.parser.api.ast.type.FieldSpec(
                            field.getName(), org.pangrova.parser.build.type.RawSqlTypeParser.parse(
                                    mapSqlTypeName(field.getType())))).toList()).toCanonicalString();
            case ARRAY -> "ARRAY(" + mapSqlTypeName(type.getComponentType()) + ")";
            case MAP -> "MAP(" + mapSqlTypeName(type.getKeyType()) + ", "
                    + mapSqlTypeName(type.getValueType()) + ")";
            case INTEGER -> "INT";
            case BIGINT -> "BIGINT";
            case SMALLINT -> "SMALLINT";
            case TINYINT -> "TINYINT";
            case FLOAT, REAL -> "FLOAT";
            case DOUBLE -> "DOUBLE";
            case BOOLEAN -> "BOOLEAN";
            case VARCHAR, CHAR -> "VARCHAR";
            case VARBINARY, BINARY -> "VARBINARY";
            case DECIMAL -> org.pangrova.planner.type.DecimalTypeMapping.toPangrova(type).getDisplayName();
            case DATE -> "DATE";
            case TIMESTAMP -> type.getPrecision() > 6 ? "TIMESTAMP_NS" : "TIMESTAMP";
            case TIMESTAMP_TZ, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> throw new IllegalArgumentException(
                    "CTAS cannot preserve timezone timestamp precision in the destination schema: " + type);
            case TIME -> "TIME";
            case INTERVAL_YEAR, INTERVAL_YEAR_MONTH, INTERVAL_MONTH -> "BIGINT";
            case INTERVAL_DAY, INTERVAL_DAY_HOUR, INTERVAL_DAY_MINUTE, INTERVAL_DAY_SECOND,
                 INTERVAL_HOUR, INTERVAL_HOUR_MINUTE, INTERVAL_HOUR_SECOND,
                 INTERVAL_MINUTE, INTERVAL_MINUTE_SECOND, INTERVAL_SECOND -> "BIGINT";
            default -> throw new IllegalArgumentException(
                    "Unsupported SQL type for CTAS schema derivation: " + sqlType);
        };
    }

    // ── Plan metadata ──

    public List<String> columnNames() {
        return List.copyOf(columnNames);
    }

    // ── Query classification predicates ──

    public boolean isConstant() {
        return PangrovaPlanner.isFoldedConstant(plan);
    }

    public boolean isZeroFetchSort() {
        return PangrovaPlanner.isZeroFetchSort(plan);
    }

    public boolean isMergeOperation() {
        return PangrovaPlanner.isMergeOperation(plan);
    }

    public boolean containsUnnest() {
        return PangrovaPlanner.containsUnnest(plan);
    }

    public boolean isTablelessConstant() {
        return PangrovaPlanner.isTablelessConstant(plan);
    }

    public String planExplanation() {
        return plan.explain();
    }

    /**
     * Returns a stable digest of the fully rewritten plan.
     *
     * <p>Callers that use this value for result-cache isolation must invoke it
     * only after row filters and column masks have been applied. The digest
     * includes filter and projection expressions, so a change to an effective
     * security policy cannot reuse an entry produced by the previous policy.</p>
     */
    public String effectivePlanDigest() {
        return PlanHasher.planHash(plan);
    }

    /** Serializes this protected relation without reparsing an unprotected SQL string. */
    public byte[] serializeValidated(SqlCompiler compiler) {
        return serializeValidatedFragment(compiler).planBytes();
    }

    private org.pangrova.planner.api.fragment.SerializedPlanFragment serializeValidatedFragment(SqlCompiler compiler) {
        return compiler.convertValidateAndSerializeFragment(plan, columnNames);
    }

    /** The compiler-owned protected write input and its exact synchronous INSERT observations. */
    @org.pangrova.common.api.annotation.Internal
    public record CompiledWriteInput(org.pangrova.planner.api.fragment.SerializedPlanFragment serialized,
                                     Optional<GeneratedSynchronousInsertProof> synchronousInsert) { }

    /** Observes the actual protected compilation once; callers cannot supply a different serialized plan. */
    public CompiledWriteInput observeWriteInput(SqlCompiler compiler) {
        var fragment = serializeValidatedFragment(compiler);
        if (!(plan instanceof TableModify modify) || modify.getOperation() != TableModify.Operation.INSERT) {
            return new CompiledWriteInput(fragment, Optional.empty());
        }
        var metadata = org.pangrova.planner.declaration.CompiledWriteDeclaration.metadata(modify);
        var declaration = org.pangrova.planner.declaration.CompiledWriteDeclaration.capture(modify);
        var proof = metadata.flatMap(value -> declaration.flatMap(current ->
                GeneratedSynchronousInsertProof.observe(current, value, fragment)));
        return new CompiledWriteInput(fragment, proof);
    }

    /** Whether this plan can be evaluated independently on each source partition. */
    public boolean isSplitIndependent() {
        return PartitionLocalPlanInspector.isIndependent(plan);
    }

    /**
     * Returns whether this secured plan is safe for ordinary result caching.
     * External AI/FILE invocations and non-deterministic expressions are never
     * cached because provider state, policy, usage accounting, and side effects
     * are not represented by relational source invalidation events.
     */
    public boolean isResultCacheSafe() {
        return RelationalReplaySafety.cacheable(plan);
    }

    /**
     * Returns whether the plan reads exactly one table through projections and
     * filters only.
     *
     * <p>This is the shape an append-only refresh can evaluate over a snapshot
     * delta: replaying the definition over {@code (from, to]} and appending the
     * rows is equivalent to a full recomputation only when no row can disappear
     * (joins, aggregates, unions, limits, sorting, distinctness, or windows can
     * all change without an append).</p>
     *
     * @return true when the plan is a single-table projection/filter scan
     */
    public boolean isAppendOnlyScanCompatible() {
        return scanCount(plan) == 1 && isProjectionFilterScan(plan);
    }

    /**
     * Returns whether this plan is a single-table grouping aggregate that can be
     * recomputed one partition at a time.
     *
     * <p>The plan must read one table through projections and filters and then
     * group with a single, non-empty grouping set. Grouping sets, windows,
     * joins, set operations, sorting, and limits can make a source partition
     * contribute to rows owned by another partition, so they are rejected.</p>
     *
     * @return true when the plan is a partition-local grouping aggregate
     */
    public boolean isPartitionLocalAggregate() {
        return scanCount(plan) == 1 && isAggregateShape(plan);
    }

    private static boolean isAggregateShape(RelNode node) {
        if (node instanceof org.apache.calcite.rel.core.Aggregate aggregate) {
            return !aggregate.hasEmptyGroup()
                    && aggregate.getGroupSets().size() == 1
                    && aggregate.getInputs().size() == 1
                    && isProjectionFilterScan(aggregate.getInput());
        }
        if (node instanceof org.apache.calcite.rel.core.Project
                || node instanceof org.apache.calcite.rel.core.Filter
                || node instanceof org.apache.calcite.rel.core.Calc) {
            return node.getInputs().size() == 1 && isAggregateShape(node.getInput(0));
        }
        return false;
    }

    private static boolean isProjectionFilterScan(RelNode node) {
        if (node instanceof TableScan) {
            return true;
        }
        if (node instanceof org.apache.calcite.rel.core.Project
                || node instanceof org.apache.calcite.rel.core.Filter
                || node instanceof org.apache.calcite.rel.core.Calc) {
            return node.getInputs().size() == 1 && isProjectionFilterScan(node.getInput(0));
        }
        return false;
    }

    private static int scanCount(RelNode node) {
        if (node instanceof TableScan) {
            return 1;
        }
        int count = 0;
        for (RelNode input : node.getInputs()) {
            count += scanCount(input);
        }
        return count;
    }

    // ── Table reference extraction (for access control, cache, lineage) ──

    public List<List<String>> tableReferences() {
        List<List<String>> refs = new ArrayList<>();
        collectTableRefsRecursive(plan, refs);
        return List.copyOf(refs);
    }

    private static void collectTableRefsRecursive(RelNode node, List<List<String>> refs) {
        if (node instanceof TableScan scan) {
            refs.add(PlanTable.require(scan).getQualifiedName());
        }
        for (RelNode input : node.getInputs()) {
            collectTableRefsRecursive(input, refs);
        }
    }

    /** Read authorities retained from compiled scans; display names are only diagnostics. */
    public List<PlanningRelationAuthority> readRelations() {
        List<PlanningRelationAuthority> reads = new ArrayList<>();
        collectReadRelations(plan, reads);
        return List.copyOf(reads);
    }

    private static void collectReadRelations(RelNode node, List<PlanningRelationAuthority> reads) {
        if (node instanceof TableScan scan) {
            reads.add(PlanTable.requireReadAuthority(scan));
        }
        for (RelNode input : node.getInputs()) {
            collectReadRelations(input, reads);
        }
    }

    // ── Security policy application ──

    /**
     * Applies column masking policies and returns the transformed query.
     * Delegates to the applier which operates on the internal RelNode.
     */
    public PlannedQuery applyColumnMasks(ColumnMaskApplier applier, UserIdentity identity) {
        RelNode transformed = applier.applyColumnMasks(plan, identity);
        return transformed == plan ? this : withPlan(transformed);
    }

    public PlannedQuery applyAuthorizedMasks(ColumnMaskApplier applier,
            AccessControl.ReadAuthorization authorization) {
        RelNode transformed = applier.applyAuthorizedMasks(plan, authorization);
        return transformed == plan ? this : withPlan(transformed);
    }

    /**
     * Applies row-level security filters and returns the transformed query.
     * Delegates to the applier which operates on the internal RelNode.
     */
    public PlannedQuery applyRowFilters(RowFilterApplier applier, UserIdentity identity) {
        RelNode transformed = applier.applyRowFilters(plan, identity);
        return transformed == plan ? this : withPlan(transformed);
    }

    public PlannedQuery applyAuthorizedFilters(RowFilterApplier applier,
            AccessControl.ReadAuthorization authorization) {
        RelNode transformed = applier.applyAuthorizedFilters(plan, authorization);
        return transformed == plan ? this : withPlan(transformed);
    }

    // ── Column-level lineage (planner-internal Calcite analysis) ──

    /** Extracts complete column derivations; unknown origins reject the compiled query. */
    public List<ColumnDerivation> columnLineage() {
        return LINEAGE_EXTRACTOR.extract(plan);
    }

    // ── DML write target (for DML context registration) ──

    /**
     * Returns the DML write target of this query, when the plan contains a table modify.
     *
     * @return write target with qualified table name and operation, or empty for read-only queries
     */
    public Optional<DmlWriteTarget> dmlWriteTarget() {
        return findTableModify(plan).map(modify ->
                new DmlWriteTarget(
                        PlanTable.require(modify).getQualifiedName(),
                        PlannedDmlOperation.fromCalciteName(
                                modify.getOperation().name()),
                        org.pangrova.planner.declaration.CompiledWriteDeclaration.capture(modify),
                        modify.getOperation() == TableModify.Operation.DELETE ? PlanTable.deleteMutationMode(modify)
                                : DeleteMutationMode.COPY_ON_WRITE,
                        mergeMutationMode(modify)));
    }

    private static MergeMutationMode
            mergeMutationMode(TableModify modify) {
        return modify instanceof org.apache.calcite.rel.logical.LogicalTableModify logical
                && !PlanTable.usesStableRowUpdate(modify)
                && OriginalMergeAction.selected(logical)
                        != OriginalMergeAction.NONE
                ? MergeMutationMode.ORDERED_ACTIONS
                : MergeMutationMode.COPY_ON_WRITE;
    }

    public static final int MAX_STABLE_TAKE_ROWS = 4096;

    /** Reorder an authenticated projection by caller-supplied logical IDs, preserving repeated requests. */
    public PlannedQuery withStableTake(List<Long> ids, long version, String ordinal) {
        if (!physicalToLogical.isEmpty() || !ordinal.matches("[a-zA-Z_][a-zA-Z_0-9]{0,62}")) {
            throw new IllegalArgumentException("Stable take requires an original protected projection");
        }
        var names = new java.util.ArrayList<>(queryOutputColumns());
        names.add(ordinal);
        return new PlannedQuery(StableTake.take(plan, List.copyOf(ids), version, ordinal), names, physicalToLogical);
    }

    /** The protected target supplies an internal old row ID for each matched update. */
    public boolean usesStableRowUpdate() {
        return plan instanceof TableModify modify && PlanTable.usesStableRowUpdate(modify);
    }

    /** Reject rebinding the old row IDs to a different source revision or table incarnation. */
    public void requireCurrentStableRowUpdateTarget(ConnectorTableHandle current) {
        if (!(plan instanceof TableModify modify) || !PlanTable.usesStableRowUpdate(modify)
                || !current.supportsStableRowUpdate()
                || PlanTable.selectedHandle(modify).filter(current::equals).isEmpty()) {
            throw new IllegalStateException("Stable row update target changed after protected compilation");
        }
    }

    /** An anti join against an older target cannot be committed as an append to a newer head. */
    public void requireCurrentMergeTarget(ConnectorTableHandle current) {
        if (!(plan instanceof TableModify modify) || modify.getOperation() != TableModify.Operation.MERGE) {
            throw new IllegalArgumentException("Expected a protected MERGE target");
        }
        var original = PlanTable.selectedHandle(modify);
        if ((current.requiresStableRowIdentity()
                || original.filter(ConnectorTableHandle::requiresStableRowIdentity).isPresent())
                && original.filter(current::equals).isEmpty()) {
            throw new IllegalStateException("Stable MERGE target changed after protected compilation");
        }
    }

    /** Captures the original parsed MERGE actions only after the normal protected compilation. */
    public PlannedQuery withOriginalMergeActions(org.pangrova.parser.api.ast.statement.dml.MergeStatement statement) {
        if (!(plan instanceof org.apache.calcite.rel.logical.LogicalTableModify modify)
                || modify.getOperation() != TableModify.Operation.MERGE) {
            throw new IllegalArgumentException("Original MERGE requires one protected root modification");
        }
        var selected = OriginalMergeAction.attach(modify, statement);
        if (selected == plan) {
            return this;
        }
        // Each action branch may re-evaluate the same source. The original fixed
        // snapshot contract permits only stable protected inputs, not volatile calls.
        var action = OriginalMergeAction.selected(selected);
        boolean repeats = action.inserts() && (action.deletes() || action.updates());
        if (action.updates() && PlanTable.mergeMutationMode(modify) == MergeMutationMode.ORDERED_ACTIONS) {
            // Key relocation has two matched branches even without an INSERT clause.
            var updated = modify.getUpdateColumnList();
            if (updated == null || updated.isEmpty()) {
                throw new IllegalArgumentException("Original MERGE requires its update assignments");
            }
            repeats |= PlanTable.mutationKeyColumns(modify).stream().anyMatch(updated::contains);
        }
        if (!RelationalReplaySafety.mergeInput(modify.getInput(), repeats)) {
            throw new IllegalArgumentException("Original MERGE requires stable protected source expressions");
        }
        return withPlan(selected);
    }

    /**
     * Returns the actual relational input of an INSERT plan after its policy
     * transformations and target column coercions, never a separately reparsed SELECT.
     */
    public PlannedQuery insertReadInput() {
        if (!(plan instanceof TableModify modify) || modify.getOperation() != TableModify.Operation.INSERT
                || modify.getInputs().size() != 1 || findTableModify(modify.getInput()).isPresent()) {
            throw new IllegalArgumentException("Retained write input requires one root INSERT");
        }
        RelNode input = modify.getInput();
        return new PlannedQuery(input, input.getRowType().getFieldNames(), physicalToLogical);
    }

    private static Optional<TableModify> findTableModify(RelNode node) {
        if (node instanceof TableModify modify) {
            return Optional.of(modify);
        }
        for (RelNode input : node.getInputs()) {
            Optional<TableModify> found = findTableModify(input);
            if (found.isPresent()) {
                return found;
            }
        }
        return Optional.empty();
    }

    // ── Plan fragmentation ──

    /** A file-only output grant cannot also authorize independent table scans. */
    public PlannedQuery withIsolatedWriteInputs() {
        var isolated = PlanFragmenter.isolateWriteInputs(plan);
        return isolated == plan ? this : withPlan(isolated);
    }

    public FragmentedPlan fragmentCurrentPaimonDelete(QualifiedTableName target, String tableUuid, long snapshot) {
        if (!(plan instanceof TableModify modify) || modify.getOperation() != TableModify.Operation.DELETE
                || PlanTable.deleteMutationMode(modify) != DeleteMutationMode.MATCHED_ROWS
                || !QualifiedTableName.resolve(PlanTable.require(modify).getQualifiedName()).equals(target)
                || snapshot <= 0 || usesStableRowUpdate()) throw invalidPaimonDelete();
        var input=modify.getInput();
        // This deliberately has no join, exchange, subquery or second scan.
        while (input instanceof org.apache.calcite.rel.core.Filter || input instanceof org.apache.calcite.rel.core.Project) {
            input = input.getInput(0);
        }
        if (!(input instanceof TableScan scan) || !PlanTable.requireReadAuthority(scan).base().equals(target)) {
            throw invalidPaimonDelete();
        }
        var sources=splitSources();
        if (sources.size()!=1 || sources.get(0).stableRowId() || !sources.get(0).relationAuthority().base().equals(target)) {
            throw invalidPaimonDelete();
        }
        var read=sources.get(0).readBinding().orElseThrow(PlannedQuery::invalidPaimonDelete);
        var identity=read.schemaIdentity().orElseThrow(PlannedQuery::invalidPaimonDelete).tableIdentity();
        if (!"PAIMON".equals(identity.format()) || !tableUuid.equals(identity.formatTableUuid())
                || read.snapshotId().orElse(-1)!=snapshot || read.physicalOwner().isEmpty()
                || read.handle().plannedDeleteMode()!=DeleteMutationMode.MATCHED_ROWS
                || read.handle().mutationKeyColumns().isEmpty()) throw invalidPaimonDelete();
        // Preserve the complete admitted writer input. No already-fragmented exchange is removed or replayed.
        var fragment=new PlanFragment(plan,PlanFragment.estimateBytes(plan),PlanFragment.estimateRows(plan));
        return new FragmentedPlan(List.of(new PlanStage(0,fragment,1,"OUTPUT")),List.of(),java.util.Map.of(),List.of());
    }

    /** The original ordered writer stays indivisible: each real named scan receives the same complete native bucket roster. */
    public FragmentedPlan fragmentCurrentPaimonMerge(QualifiedTableName target,String uuid,long snapshot,
            org.pangrova.protocol.catalog.PaimonMutationActions actions,com.google.protobuf.ByteString compiled) {
        if (!(plan instanceof org.apache.calcite.rel.logical.LogicalTableModify modify)
                || modify.getOperation()!=TableModify.Operation.MERGE || PlanTable.mergeMutationMode(modify)!=MergeMutationMode.ORDERED_ACTIONS
                || !QualifiedTableName.resolve(PlanTable.require(modify).getQualifiedName()).equals(target)
                || snapshot<=0 || usesStableRowUpdate() || actions.modeTag()!=2) throw invalidPaimonDelete();
        var original=OriginalMergeAction.selected(modify);
        int mask=(original.inserts()?1:0)|(original.updates()?2:0)|(original.deletes()?4:0);
        var sources=splitSources();
        if(mask!=actions.mask() || sources.size()!=1 || sources.get(0).stableRowId()
                || !sources.get(0).relationAuthority().base().equals(target)) throw invalidPaimonDelete();
        var read=sources.get(0).readBinding().orElseThrow(PlannedQuery::invalidPaimonDelete);
        var identity=read.schemaIdentity().orElseThrow(PlannedQuery::invalidPaimonDelete).tableIdentity();
        if (!"PAIMON".equals(identity.format()) || !uuid.equals(identity.formatTableUuid())
                || read.snapshotId().orElse(-1)!=snapshot || read.physicalOwner().isEmpty()
                || read.handle().mergeMutationMode()!=MergeMutationMode.ORDERED_ACTIONS) throw invalidPaimonDelete();
        org.pangrova.protocol.catalog.PaimonOrderedMergePlan.requireKeys(compiled,
                String.join(".",target.catalog(),target.schema(),target.table()),read.handle().mutationKeyColumns());
        var fragment=new PlanFragment(plan,PlanFragment.estimateBytes(plan),PlanFragment.estimateRows(plan));
        return new FragmentedPlan(List.of(new PlanStage(0,fragment,1,"OUTPUT")),List.of(),java.util.Map.of(),List.of());
    }

    private static IllegalArgumentException invalidPaimonDelete() {
        return new IllegalArgumentException("Expected one current fixed-PK DELETE with its original exact native input");
    }

    public FragmentedPlan fragment(int parallelismOverride) {
        return PlanFragmenter.fragment(plan, parallelismOverride);
    }

    public FragmentedPlan fragment() {
        return PlanFragmenter.fragment(plan, -1);
    }

    /** Caps exchange cohorts before their partition identities enter the stage graph. */
    public FragmentedPlan fragmentForCluster(int clusterParallelismLimit) {
        return PlanFragmenter.fragment(plan, -1,
                StageTerminalPurpose.QUERY_RESULT,
                clusterParallelismLimit);
    }

    FragmentedPlan fragmentForCluster(int clusterParallelismLimit,
            java.util.function.Supplier<List<org.pangrova.protocol.function.catalog.FunctionCatalogView>>
                    catalogueSource,
            java.util.function.IntUnaryOperator driverEstimate, boolean supportsBroadcastExchange) {
        return PlanFragmenter.fragment(plan, -1, StageTerminalPurpose.QUERY_RESULT, clusterParallelismLimit,
                false, catalogueSource, driverEstimate, supportsBroadcastExchange);
    }

    /** Carries physical identity through producer/exchange/merge and trims only final output. */
    public FragmentedPlan fragmentWithPhysicalRetrievalIdentity() {
        return fragmentWithPhysicalRetrievalIdentity(128);
    }

    /** Builds a retrieval plan within the admitted cluster parallelism limit. */
    public FragmentedPlan fragmentWithPhysicalRetrievalIdentity(int clusterParallelismLimit) {
        return fragmentWithPhysicalRetrievalIdentity(clusterParallelismLimit, false);
    }

    /** Gives retrieval fusion and reranking a separate complete output stage even with a single producer. */
    public FragmentedPlan fragmentWithPhysicalRetrievalIdentity(
            int clusterParallelismLimit, boolean needsRetrievalReducer) {
        return fragmentWithPhysicalRetrievalIdentity(clusterParallelismLimit, needsRetrievalReducer, true);
    }

    /** Fragments retrieval using the selected transport's exchange capabilities. */
    public FragmentedPlan fragmentWithPhysicalRetrievalIdentity(int clusterParallelismLimit,
            boolean needsRetrievalReducer, boolean supportsBroadcastExchange) {
        RelNode extended = org.pangrova.planner.retrieval.PhysicalRetrievalIdentityRewriter.rewrite(plan);
        FragmentedPlan fragments = PlanFragmenter.fragment(extended, -1,
                StageTerminalPurpose.QUERY_RESULT, clusterParallelismLimit, needsRetrievalReducer,
                List::of, ignored -> 0, supportsBroadcastExchange);
        int visibleCount = plan.getRowType().getFieldCount();
        var stages = fragments.stages().stream().map(stage -> {
            if (!stage.taskType().equals("OUTPUT")) {
                return stage;
            }
            RelNode output = stage.fragment().planNode;
            List<RexNode> expressions = plan instanceof LogicalProject project
                    ? project.getProjects() : java.util.stream.IntStream
                    .range(0, visibleCount).mapToObj(index ->
                            (org.apache.calcite.rex.RexNode) org.apache.calcite.rex.RexInputRef.of(
                                    index, output.getRowType())).toList();
            var visible = org.apache.calcite.rel.logical.LogicalProject.create(
                    output, List.of(), expressions, plan.getRowType().getFieldNames());
            return new PlanStage(stage.stageId(), new PlanFragment(visible,
                    stage.fragment().estimatedShuffleBytes(), stage.fragment().estimatedShuffleRows()),
                    stage.parallelism(), stage.taskType());
        }).toList();
        return new FragmentedPlan(stages, fragments.transfers(), fragments.stageDependencies(), List.of());
    }

    /** Serializes only this protected plan's exchange stages; no original SQL retry or persisted node is needed. */
    public AuthorizedStageGraph serializeAuthorizedStageGraph(SqlCompiler compiler, int parallelism) {
        var purpose = StageTerminalPurpose.RELATIONAL_EXPORT;
        return AuthorizedStageGraph.compile(PlanFragmenter.fragment(plan, parallelism, purpose),
                compiler, columnNames, purpose);
    }

    /** Package-private: returns a copy with the plan replaced (used by security appliers). */
    PlannedQuery withPlan(RelNode newPlan) {
        return new PlannedQuery(newPlan, columnNames, physicalToLogical);
    }
}
