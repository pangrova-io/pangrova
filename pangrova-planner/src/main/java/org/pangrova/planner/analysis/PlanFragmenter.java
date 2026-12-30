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

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.planner.exchange.DistributedAggregateSignature;
import org.pangrova.planner.exchange.DecimalAggregateExchange;
import org.pangrova.planner.exchange.StageAggregate;
import org.pangrova.planner.enums.DistributionType;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.enums.ShuffleType;

import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalCorrelate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalAsofJoin;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.pangrova.planner.extension.GenerateSeriesRelDetail;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.ImmutableBitSet;
import org.pangrova.planner.cost.distribution.PangrovaDistribution;
import org.pangrova.planner.cost.distribution.PangrovaExchange;
import org.pangrova.planner.cost.distribution.PangrovaExchangeInput;
import org.pangrova.planner.cost.distribution.WindowPartitioning;
import org.pangrova.planner.cost.join.PangrovaBroadcastJoin;
import org.pangrova.planner.cost.join.BroadcastJoinConfig;
import org.pangrova.planner.cost.join.HashJoinConfig;
import org.pangrova.planner.cost.join.PangrovaHashJoin;
import org.pangrova.connector.api.enums.MergeMutationMode;
import org.pangrova.planner.substrait.MergeMutationLowering;
import org.apache.calcite.rel.logical.LogicalTableModify;
import org.pangrova.planner.metadata.PlanTable;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import io.substrait.proto.AggregationPhase;
import org.pangrova.protocol.function.catalog.FunctionCatalogView;
import org.pangrova.protocol.v2.BatchSerde;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.IntUnaryOperator;
import java.util.function.Supplier;

import static org.pangrova.common.validation.Preconditions.checkNotNull;
import static org.pangrova.protocol.catalog.CanonicalTaskRequests.MAX_BUILD_KEY_COLUMNS;

/**
 * Splits a physical plan into self-contained producer and consumer fragments.
 * A producer terminates in a standard Substrait exchange and a consumer starts
 * at a typed exchange-input leaf. Runtime endpoints never enter plan bytes.
 */
final class PlanFragmenter {

    private static final Logger LOG = LoggerFactory.getLogger(PlanFragmenter.class);
    private static final int DEFAULT_PARALLELISM = 4;
    private static final int SINGLE_PARALLELISM = 1;
    private static final long DEFAULT_BYTES_PER_PARTITION = 256L * 1024 * 1024;
    private static final int DEFAULT_MAX_PARALLELISM = 128;
    private static final BatchSerde EXCHANGE_SERDE = BatchSerde.BATCH_SERDE_ARROW_BATCH;

    private PlanFragmenter() {}

    static FragmentedPlan fragment(RelNode root, int sessionParallelismOverride) {
        return fragment(root, sessionParallelismOverride, StageTerminalPurpose.QUERY_RESULT);
    }

    static FragmentedPlan fragment(RelNode root, int sessionParallelismOverride,
            StageTerminalPurpose terminalPurpose) {
        return fragment(root, sessionParallelismOverride, terminalPurpose,
                DEFAULT_MAX_PARALLELISM);
    }

    static FragmentedPlan fragment(RelNode root, int sessionParallelismOverride,
            StageTerminalPurpose terminalPurpose, int clusterParallelismLimit) {
        return fragment(root, sessionParallelismOverride, terminalPurpose, clusterParallelismLimit, false);
    }

    static FragmentedPlan fragment(RelNode root, int sessionParallelismOverride,
            StageTerminalPurpose terminalPurpose, int clusterParallelismLimit, boolean needsRetrievalReducer) {
        return fragment(root, sessionParallelismOverride, terminalPurpose, clusterParallelismLimit,
                needsRetrievalReducer, List::of, ignored -> 0, true);
    }

    static FragmentedPlan fragment(RelNode root, int sessionParallelismOverride,
            StageTerminalPurpose terminalPurpose, int clusterParallelismLimit, boolean needsRetrievalReducer,
            Supplier<List<FunctionCatalogView>> catalogueSource, IntUnaryOperator driverEstimate,
            boolean supportsBroadcastExchange) {
        checkNotNull(root, "root RelNode must not be null");
        if (clusterParallelismLimit < 1) {
            throw new IllegalArgumentException("Cluster parallelism limit must be positive");
        }
        FragmentContext context = new FragmentContext(
                sessionParallelismOverride,
                DEFAULT_BYTES_PER_PARTITION,
                Math.min(DEFAULT_MAX_PARALLELISM, clusterParallelismLimit),
                checkNotNull(terminalPurpose, "terminalPurpose must not be null"), catalogueSource, driverEstimate,
                supportsBroadcastExchange);
        return context.fragment(root, needsRetrievalReducer);
    }

    static RelNode isolateWriteInputs(RelNode root) {
        if (!(root instanceof TableModify modify)
                || (modify.getOperation() != TableModify.Operation.INSERT
                        && modify.getOperation() != TableModify.Operation.MERGE)
                || !FragmentContext.containsDirectTableScan(modify.getInput())) {
            return root;
        }
        if (FragmentContext.containsCorrelatedExecution(root)) {
            throw new IllegalArgumentException("A file-only writer cannot own a correlated source scan");
        }
        // A first publication has no stable row IDs yet. Its file grant still
        // cannot read the source of an insert-only MERGE.
        if (modify.getOperation() == TableModify.Operation.MERGE
                && PlanTable.mergeMutationMode(modify) != MergeMutationMode.ORDERED_ACTIONS
                && !PlanTable.requiresStableRowIdentity(modify) && !PlanTable.usesStableRowUpdate(modify)) {
            return FragmentContext.gatherMergeInputs(modify);
        }
        if (modify.getOperation() != TableModify.Operation.INSERT) return root;
        var input = FragmentContext.enforceDistribution(modify.getInput(), PangrovaDistribution.SINGLETON);
        return modify.copy(modify.getTraitSet(), List.of(input));
    }

    static ShuffleType toShuffleType(RelDistribution.Type distributionType) {
        return switch (distributionType) {
            case BROADCAST_DISTRIBUTED -> ShuffleType.BROADCAST;
            case HASH_DISTRIBUTED -> ShuffleType.HASH;
            case RANGE_DISTRIBUTED -> ShuffleType.RANGE;
            case RANDOM_DISTRIBUTED, ROUND_ROBIN_DISTRIBUTED -> ShuffleType.ROUND_ROBIN;
            case SINGLETON -> ShuffleType.SINGLETON;
            case ANY -> ShuffleType.ANY;
        };
    }

    private static ShuffleType toShuffleType(PangrovaDistribution distribution) {
        return switch (distribution.type()) {
            case HASH -> ShuffleType.HASH;
            case BROADCAST -> ShuffleType.BROADCAST;
            case ROUND_ROBIN -> ShuffleType.ROUND_ROBIN;
            case SINGLETON -> ShuffleType.SINGLETON;
            case ANY -> ShuffleType.ANY;
        };
    }

    private static final class FragmentContext {

        private final Map<Integer, MutableStage> stages = new HashMap<>();
        private final Map<Integer, List<Integer>> dependencies = new HashMap<>();
        private final List<StageTransfer> transfers = new ArrayList<>();
        private final List<StageRuntimeFilter> runtimeFilters = new ArrayList<>();
        private final int sessionParallelismOverride;
        private final long bytesPerPartition;
        private final int maxParallelism;
        private final StageTerminalPurpose terminalPurpose;
        private final Supplier<List<FunctionCatalogView>> catalogueSource;
        private List<FunctionCatalogView> functionCatalogues;
        private final IntUnaryOperator driverEstimate;
        private final boolean supportsBroadcastExchange;
        private int nextStageId;
        private boolean liveRead;

        private FragmentContext(
                int sessionParallelismOverride,
                long bytesPerPartition,
                int maxParallelism,
                StageTerminalPurpose terminalPurpose,
                Supplier<List<FunctionCatalogView>> catalogueSource,
                IntUnaryOperator driverEstimate, boolean supportsBroadcastExchange) {
            this.catalogueSource = catalogueSource;
            this.driverEstimate = driverEstimate;
            this.supportsBroadcastExchange = supportsBroadcastExchange;
            this.sessionParallelismOverride = sessionParallelismOverride;
            this.bytesPerPartition = bytesPerPartition;
            this.maxParallelism = maxParallelism;
            this.terminalPurpose = terminalPurpose;
        }

        FragmentedPlan fragment(RelNode root, boolean needsRetrievalReducer) {
            // The canonical converter does not read the input of FETCH 0. Prune
            // it before deciding distribution, exchanges or split ownership.
            // Never modify the original validated/authorized relational plan.
            root = PlanShapeChecks.pruneZeroFetchSorts(root);
            // A correlated subtree cannot be split before its outer-row
            // binding has been turned into an ordinary join condition.
            boolean correlatedExecution = containsCorrelatedExecution(root);
            if (correlatedExecution && root instanceof TableModify modify && PlanTable.usesStableRowUpdate(modify)) {
                throw new IllegalArgumentException("Stable row updates cannot own correlated source reads");
            }
            liveRead = !correlatedExecution && !(root instanceof TableModify) && !needsRetrievalReducer
                    && terminalPurpose == StageTerminalPurpose.QUERY_RESULT;
            // A selected COUNT or quality read owns one complete scan. Split preparation proves
            // the exact whole object before this sole output can be dispatched.
            boolean selectedReadOutput = liveRead && selectedOriginalOutput(root);
            if (!correlatedExecution && !selectedReadOutput) {
                root = isolateMutationReads(enforceGlobalOperators(root, true));
            }
            // A TableModify emits rows for one fenced WRITE task, even though
            // Calcite describes its logical result as a single row count. An
            // exchange above it would carry the wrong schema and create an
            // additional writer for the same commit binding.
            int parallelism = correlatedExecution || selectedReadOutput || root instanceof TableModify
                    ? SINGLE_PARALLELISM : resolveStageParallelism(root);
            int computeStageId = createStage(root, parallelism, "COMPUTE");
            setPlan(computeStageId, rewrite(root, computeStageId, parallelism));
            if (!needsRetrievalReducer && (parallelism == SINGLE_PARALLELISM
                    || terminalPurpose == StageTerminalPurpose.RELATIONAL_EXPORT)) {
                stages.get(computeStageId).taskType = "OUTPUT";
            } else {
                addOutputStage(computeStageId);
            }
            return build();
        }

        private static boolean selectedOriginalOutput(RelNode root) {
            TableScan scan;
            if (root instanceof LogicalAggregate aggregate && aggregate.getGroupSet().isEmpty()
                    && aggregate.getGroupSets().size() == 1 && !aggregate.getAggCallList().isEmpty()) {
                var calls = aggregate.getAggCallList();
                if (calls.stream().anyMatch(call -> call.getAggregation().getKind() != SqlKind.COUNT
                        || call.isDistinct() || call.isApproximate() || call.hasFilter()
                        || !call.getCollation().getFieldCollations().isEmpty())
                        || !calls.get(0).getArgList().isEmpty()) {
                    return false;
                }
                if (calls.size() == 1 && aggregate.getInput() instanceof TableScan table) {
                    scan = table;
                } else if (calls.size() == 2 && calls.get(1).getArgList().equals(List.of(0))
                        && aggregate.getRowType().getFieldNames().equals(List.of("total_rows", "failed_rows"))
                        && aggregate.getInput() instanceof LogicalProject project && project.getProjects().size() == 1
                        && project.getProjects().get(0) instanceof RexCall value && value.getKind() == SqlKind.CASE
                        && value.getOperands().size() == 3 && qualityCondition(value.getOperands().get(0))
                        && value.getOperands().get(1) instanceof RexLiteral one
                        && one.getType().getSqlTypeName() == SqlTypeName.INTEGER && RexLiteral.intValue(one) == 1
                        && RexLiteral.isNullLiteral(value.getOperands().get(2))
                        && project.getInput() instanceof TableScan table) {
                    scan = table;
                } else return false;
            } else if (root instanceof Sort sort && sort.getCollation().getFieldCollations().isEmpty()
                    && sort.offset == null && sort.fetch instanceof RexLiteral fetch && RexLiteral.intValue(fetch) == 10
                    && sort.getInput() instanceof LogicalFilter filter && qualityCondition(filter.getCondition())
                    && filter.getInput() instanceof TableScan table) {
                scan = table;
            } else return false;
            var table = PlanTable.require(scan).unwrap(MetadataResolvedTable.class);
            return table != null && table.relationAuthority().flatMap(a -> a.selected())
                    .filter(read -> ConnectorFormat.ICEBERG.formatName().equals(read.identity().format())
                            || (ConnectorFormat.PAIMON.formatName().equals(read.identity().format())
                                    || ConnectorFormat.LANCE.formatName().equals(read.identity().format()))
                                    && read.queryPin().orElse(null) instanceof org.pangrova.connector.api.metadata.SelectedTableRead.QualityQueryPin)
                    .isPresent();
        }

        private static boolean qualityCondition(org.apache.calcite.rex.RexNode predicate) {
            return predicate instanceof RexCall check && check.getKind() == SqlKind.IS_NOT_TRUE
                    && check.getOperands().get(0) instanceof RexCall comparison
                    && comparison.getKind() == SqlKind.GREATER_THAN
                    && comparison.getOperands().get(0) instanceof RexInputRef field && field.getIndex() == 0
                    && field.getType().getSqlTypeName() == SqlTypeName.BIGINT
                    && comparison.getOperands().get(1) instanceof RexLiteral bound
                    && SqlTypeName.INT_TYPES.contains(bound.getType().getSqlTypeName()) && !bound.isNull();
        }

        // Published source revisions need a READ task with its own provider lease.
        // Keep the authorized predicates on the producer, and gather the complete
        // rows before the single fenced writer evaluates the merge actions.
        private static RelNode isolateMutationReads(RelNode root) {
            if (!(root instanceof TableModify modify)) return root;
            if (PlanTable.usesStableRowUpdate(modify)) {
                return org.pangrova.planner.substrait.StableRowMutation.stage((LogicalTableModify) modify,
                        source -> enforceDistribution(source, PangrovaDistribution.SINGLETON));
            }
            RelNode input = modify.getInput();
            if (modify.getOperation() == TableModify.Operation.DELETE
                    && PlanTable.deleteMutationMode(modify).selectsMatches()) {
                // The DELETE converter discards Calcite's outer projection.
                input = input instanceof LogicalProject project
                        ? project.copy(project.getTraitSet(), List.of(
                                enforceDistribution(project.getInput(), PangrovaDistribution.SINGLETON)))
                        : enforceDistribution(input, PangrovaDistribution.SINGLETON);
            } else if (modify.getOperation() == TableModify.Operation.MERGE
                    && (PlanTable.mergeMutationMode(modify) == MergeMutationMode.ORDERED_ACTIONS
                            || PlanTable.requiresStableRowIdentity(modify))) {
                var isolated = gatherMergeInputs(modify);
                // An insert-only MERGE retains its native anti join. Its writer can read
                // the exchange streams, but its output lease cannot read either table.
                if (PlanTable.mergeMutationMode(modify) != MergeMutationMode.ORDERED_ACTIONS) return isolated;
                // Lower before allocating exchange IDs. Every branch consumes its own
                // immutable source and target streams, including key relocation.
                return MergeMutationLowering.stage((LogicalTableModify) isolated);
            } else {
                return root;
            }
            return modify.copy(modify.getTraitSet(), List.of(input));
        }

        private static RelNode gatherMergeInputs(TableModify modify) {
            var project = PlanTable.originalMergeProjection(modify);
            var join = (LogicalJoin) project.getInput();
            var gathered = join.copy(join.getTraitSet(), List.of(
                    enforceDistribution(join.getLeft(), PangrovaDistribution.SINGLETON),
                    enforceDistribution(join.getRight(), PangrovaDistribution.SINGLETON)));
            var projected = project.copy(project.getTraitSet(), List.of(gathered));
            return modify.copy(modify.getTraitSet(), List.of(projected));
        }

        private static boolean isLateralSeries(LogicalCorrelate correlate) {
            return GenerateSeriesRelDetail.invocation(correlate.getRight()).isPresent();
        }

        private static boolean containsCorrelatedExecution(RelNode node) {
            if (node instanceof LogicalCorrelate correlate) {
                RelNode right = correlate.getRight();
                boolean nativeUnnest = right instanceof Uncollect
                        || right instanceof LogicalProject project
                                && project.getInput() instanceof Uncollect;
                if (!correlate.getRequiredColumns().isEmpty() && !nativeUnnest && !isLateralSeries(correlate)) {
                    return true;
                }
                while (right instanceof LogicalProject project) {
                    right = project.getInput();
                }
                if (right instanceof LogicalAggregate aggregate
                        && aggregate.getGroupCount() == 0
                        && aggregate.getInput() instanceof LogicalFilter) {
                    return true;
                }
            }
            for (RelNode input : node.getInputs()) {
                if (containsCorrelatedExecution(input)) {
                    return true;
                }
            }
            return false;
        }

        /** Aggregates, windows and global ordering require a semantically complete input distribution. */
        private RelNode enforceGlobalOperators(RelNode node, boolean root) {
            if (liveRead) {
                node = projectBeforeSort(node);
            }
            if (!node.getInputs().isEmpty()) {
                List<RelNode> inputs = new ArrayList<>(node.getInputs().size());
                boolean changed = false;
                for (RelNode input : node.getInputs()) {
                    RelNode rewritten = enforceGlobalOperators(input, false);
                    inputs.add(rewritten);
                    changed |= rewritten != input;
                }
                if (changed) {
                    node = node.copy(node.getTraitSet(), inputs);
                }
            }
            if (node instanceof LogicalAsofJoin join) {
                var temporal = materializeTemporalInputs(join);
                boolean v2 = join.getHints().stream().anyMatch(hint -> hint.hintName.equals(
                        org.pangrova.planner.sqlnode.ExplicitTemporalJoin.PLANNER_HINT)
                        && (hint.listOptions.size() == 6 || hint.listOptions.size() == 7));
                // A V2 relation never publishes a direct result from a match task, even if
                // the partition count is one. The existing external Shuffle generation
                // seals every successful producer before its downstream may run.
                return v2 ? enforceDistribution(temporal, PangrovaDistribution.SINGLETON) : temporal;
            }
            if (!supportsBroadcastExchange && node instanceof PangrovaBroadcastJoin join) {
                var build = exchangeBoundary(join.getRight());
                if (build == null || build.distribution().type() != DistributionType.BROADCAST) {
                    throw new IllegalArgumentException("Physical broadcast join lacks its build exchange");
                }
                node = materializeHashJoin(join, build.input());
            } else if (liveRead && node instanceof LogicalJoin join) {
                node = materializeJoinInputs(join);
            }
            if (node instanceof Aggregate aggregate
                    && !hasOnlyLocalSourceLeaves(aggregate.getInput())) {
                // Repartitioning a singleton producer creates multiple independent
                // aggregate owners without adding scan parallelism. Gather its rows
                // at one owner so each group has exactly one final result.
                int producers = resolveStageParallelism(aggregate.getInput());
                if (aggregate instanceof LogicalAggregate logical) {
                    if (liveRead && containsDirectTableScan(logical.getInput())) {
                        var bindings = DecimalAggregateExchange.select(logical, this::functionCatalogues, producers,
                                driverEstimate.applyAsInt(producers));
                        if (!bindings.isEmpty()) {
                            return reduceDecimalBeforeExchange(logical, bindings);
                        }
                    }
                    if (canReduceBeforeExchange(logical, producers)) {
                        return reduceBeforeExchange(logical);
                    }
                }
                boolean parallelProducer = producers > SINGLE_PARALLELISM;
                PangrovaDistribution distribution = parallelProducer && (aggregate.getGroupSets() == null
                        || aggregate.getGroupSets().size() == 1)
                        && !aggregate.getGroupSet().isEmpty()
                        ? PangrovaDistribution.hash(aggregate.getGroupSet().asList())
                        : PangrovaDistribution.SINGLETON;
                RelNode input = enforceDistribution(aggregate.getInput(), distribution);
                if (input != aggregate.getInput()) {
                    return aggregate.copy(aggregate.getTraitSet(), input,
                            aggregate.getGroupSet(), aggregate.getGroupSets(),
                            aggregate.getAggCallList());
                }
            }
            if (node instanceof Window window && !hasOnlyLocalSourceLeaves(window.getInput())) {
                return WindowPartitioning.enforce(window, FragmentContext::enforceDistribution);
            }
            if (node instanceof Sort sort
                    && !(root && terminalPurpose == StageTerminalPurpose.QUERY_RESULT
                            && sort.fetch != null
                            && (sort.offset == null || RexLiteral.intValue(sort.offset) == 0))
                    && !hasOnlyLocalSourceLeaves(sort.getInput())) {
                RelNode input = enforceDistribution(sort.getInput(),
                        PangrovaDistribution.SINGLETON);
                if (input != sort.getInput()) {
                    return sort.copy(sort.getTraitSet(), input,
                            sort.getCollation(), sort.offset, sort.fetch);
                }
            }
            return node;
        }

        private static RelNode projectBeforeSort(RelNode node) {
            // Calcite can place a narrow projection above Sort. Move its field
            // selection below the sort before enforcing the gather distribution.
            if (!(node instanceof LogicalProject project) || !(project.getInput() instanceof Sort sort)
                    || project.getProjects().isEmpty()
                    || !project.getProjects().stream().allMatch(RexInputRef.class::isInstance)) {
                return node;
            }
            var input = sort.getInput();
            if (!(input instanceof LogicalTableScan)
                    && !(input instanceof LogicalFilter filter && filter.getInput() instanceof LogicalTableScan)) {
                return node;
            }
            var fields = project.getProjects().stream().map(RexInputRef.class::cast)
                    .map(RexInputRef::getIndex).toList();
            if (fields.size() >= input.getRowType().getFieldCount()
                    || new java.util.HashSet<>(fields).size() != fields.size()) {
                return node;
            }
            var ordering = sort.getCollation().getFieldCollations();
            if (ordering.stream().anyMatch(key -> !fields.contains(key.getFieldIndex()))) {
                return node;
            }
            var remapped = RelCollations.of(ordering.stream()
                    .map(key -> key.withFieldIndex(fields.indexOf(key.getFieldIndex()))).toList());
            var projection = project.copy(input.getTraitSet().replace(RelCollations.EMPTY),
                    input, project.getProjects(), project.getRowType());
            return sort.copy(sort.getTraitSet().replace(remapped), projection, remapped, sort.offset, sort.fetch);
        }

        private static boolean canReduceBeforeExchange(LogicalAggregate aggregate, int producers) {
            int groupCount = aggregate.getGroupCount();
            if (producers <= SINGLE_PARALLELISM
                    || aggregate.getGroupSets().size() != 1 || aggregate.getAggCallList().isEmpty()
                    || !containsDirectTableScan(aggregate.getInput())
                    || !aggregate.getAggCallList().stream().allMatch(FragmentContext::hasExactScalarMerge)) {
                return false;
            }
            var metadata = aggregate.getCluster().getMetadataQuery();
            var input = aggregate.getInput();
            Double inputRows = metadata.getRowCount(input);
            if (inputRows == null || !Double.isFinite(inputRows) || inputRows <= producers) return false;
            if (groupCount == 0) return true;
            // Charge for each observed combination when joint cardinality is unavailable.
            double groups = 1;
            for (int ordinal : aggregate.getGroupSet()) {
                var origin = metadata.getColumnOrigin(input, ordinal);
                if (origin == null || origin.isDerived()) {
                    LOG.debug("event=group_aggregate_distribution_retained reason=missing_direct_column_origin");
                    return false;
                }
                var source = origin.getOriginTable();
                var table = source.unwrap(MetadataResolvedTable.class);
                if (table == null) {
                    LOG.debug("event=group_aggregate_distribution_retained reason=no_selected_connector_snapshot");
                    return false;
                }
                var column = source.getRowType().getFieldNames().get(origin.getOriginColumnOrdinal());
                var statistics = table.selectedColumnStatistics(column);
                if (statistics.ndv() < 0) {
                    LOG.debug("event=group_aggregate_distribution_retained reason=unknown_column_cardinality column={}",
                            column);
                    return false;
                }
                double cardinality = statistics.ndv() + (statistics.nullCount() == 0 ? 0.0 : 1.0);
                groups *= Math.max(cardinality, 1);
                if (groups * producers >= inputRows) return false;
            }
            double partialRows = groups * producers;
            var rawWidth = metadata.getAverageRowSize(input);
            var resultWidth = metadata.getAverageRowSize(aggregate);
            LOG.debug("event=group_aggregate_exchange_estimates input_rows={} partial_rows={}"
                    + " input_row_bytes={} partial_row_bytes={} producers={}",
                    inputRows, partialRows, rawWidth, resultWidth, producers);
            return partialRows < inputRows && rawWidth != null && resultWidth != null
                    && Double.isFinite(rawWidth) && Double.isFinite(resultWidth) && rawWidth > 0 && resultWidth > 0
                    && partialRows * resultWidth < inputRows * rawWidth;
        }

        private static boolean hasExactScalarMerge(AggregateCall call) {
            if (call.isDistinct() || call.isApproximate() || call.ignoreNulls() || call.distinctKeys != null
                    || call.hasCollation() || !call.rexList.isEmpty()) {
                return false;
            }
            return switch (call.getAggregation().getKind()) {
                case COUNT -> true;
                case MIN, MAX -> switch (call.getType().getSqlTypeName()) {
                    case TINYINT, SMALLINT, INTEGER, BIGINT -> true;
                    default -> false;
                };
                default -> false;
            };
        }

        private List<FunctionCatalogView> functionCatalogues() {
            if (functionCatalogues == null) {
                functionCatalogues = catalogueSource.get();
            }
            return functionCatalogues;
        }

        private static RelNode reduceDecimalBeforeExchange(LogicalAggregate aggregate,
                List<DistributedAggregateSignature> bindings) {
            var input = aggregate.getInput();
            var typeFactory = aggregate.getCluster().getTypeFactory();
            var stateType = typeFactory.createTypeWithNullability(
                    typeFactory.createSqlType(SqlTypeName.VARBINARY), true);
            var fields = typeFactory.builder();
            for (var field : aggregate.getRowType().getFieldList()) {
                fields.add(field.getName(), stateType);
            }
            var calls = aggregate.getAggCallList();
            var local = new StageAggregate(input.getTraitSet().replace(PangrovaDistribution.ANY), input,
                    calls, fields.build(), AggregationPhase.AGGREGATION_PHASE_INITIAL_TO_INTERMEDIATE, bindings);
            var exchanged = enforceDistribution(local, PangrovaDistribution.SINGLETON);
            return new StageAggregate(aggregate.getTraitSet(), exchanged, calls, aggregate.getRowType(),
                    AggregationPhase.AGGREGATION_PHASE_INTERMEDIATE_TO_RESULT, bindings);
        }

        private static RelNode reduceBeforeExchange(LogicalAggregate aggregate) {
            RelNode input = aggregate.getInput();
            var local = aggregate.copy(input.getTraitSet().replace(PangrovaDistribution.ANY), input,
                    aggregate.getGroupSet(), aggregate.getGroupSets(), aggregate.getAggCallList());
            int groupCount = aggregate.getGroupCount();
            var groupKeys = ImmutableBitSet.range(groupCount);
            var distribution = groupCount == 0 ? PangrovaDistribution.SINGLETON
                    : PangrovaDistribution.hash(groupKeys.asList());
            RelNode exchanged = enforceDistribution(local, distribution);
            List<AggregateCall> merges = new ArrayList<>(aggregate.getAggCallList().size());
            for (int index = 0; index < aggregate.getAggCallList().size(); index++) {
                AggregateCall call = aggregate.getAggCallList().get(index);
                var operator = call.getAggregation().getKind() == SqlKind.COUNT
                        ? SqlStdOperatorTable.SUM0 : call.getAggregation();
                // Only the local measure owns the raw argument and FILTER mask.
                // SUM0 preserves COUNT's zero for no input. MIN and MAX retain null.
                merges.add(AggregateCall.create(call.getParserPosition(), operator,
                        false, false, false, List.of(), List.of(groupCount + index), -1, null, RelCollations.EMPTY,
                        call.getType(), call.getName()));
            }
            return aggregate.copy(aggregate.getTraitSet(), exchanged, groupKeys, List.of(groupKeys), merges);
        }

        private static RelNode enforceDistribution(
                RelNode input, PangrovaDistribution distribution) {
            ExchangeBoundary boundary = exchangeBoundary(input);
            if (boundary != null && boundary.distribution().equals(distribution)) {
                return input;
            }
            return new PangrovaExchange(input.getCluster(),
                    input.getTraitSet().replace(distribution), input, distribution);
        }

        private RelNode rewrite(RelNode node, int stageId, int stageParallelism) {
            ExchangeBoundary boundary = exchangeBoundary(node);
            if (boundary != null) {
                return materializeBoundary(boundary, stageId, stageParallelism);
            }
            if (node.getInputs().isEmpty()) {
                return node;
            }
            List<RelNode> rewrittenInputs = new ArrayList<>(node.getInputs().size());
            boolean changed = false;
            for (RelNode input : node.getInputs()) {
                RelNode rewritten = rewrite(input, stageId, stageParallelism);
                rewrittenInputs.add(rewritten);
                changed |= rewritten != input;
            }
            RelNode rewritten = changed ? node.copy(node.getTraitSet(), rewrittenInputs) : node;
            if (liveRead && rewritten instanceof Join join && (join instanceof PangrovaHashJoin
                    || join instanceof PangrovaBroadcastJoin)) {
                eligibleRuntimeFilter(join).ifPresent(runtimeFilters::add);
            }
            return rewritten;
        }

        private RelNode materializeBoundary(
                ExchangeBoundary boundary,
                int downstreamStageId,
                int downstreamParallelism) {
            int producerParallelism = resolveStageParallelism(boundary.input());
            int upstreamStageId = createStage(
                    boundary.input(), producerParallelism, "COMPUTE");
            RelNode producerInput = rewrite(
                    boundary.input(), upstreamStageId, producerParallelism);
            PangrovaExchange producer = boundProducer(
                    boundary, producerInput, downstreamParallelism);
            setPlan(upstreamStageId, producer);

            String exchangeId = exchangeId(upstreamStageId, downstreamStageId);
            addTransfer(boundary.distribution(), exchangeId,
                    upstreamStageId, downstreamStageId, downstreamParallelism);
            return new PangrovaExchangeInput(
                    boundary.node().getCluster(),
                    boundary.node().getTraitSet(),
                    boundary.node().getRowType(),
                    new PangrovaExchangeInput.Specification(
                            "exchange-input-" + exchangeId,
                            exchangeId,
                            upstreamStageId,
                            downstreamStageId,
                            boundary.distribution(),
                            downstreamParallelism,
                            EXCHANGE_SERDE,
                            true),
                    new PlanFragment(producerInput, 0, 0).resultColumnModels());
        }

        private PangrovaExchange boundProducer(
                ExchangeBoundary boundary,
                RelNode producerInput,
                int partitionCount) {
            PangrovaDistribution distribution = boundary.distribution();
            validateMaterializedDistribution(distribution);
            return new PangrovaExchange(
                    boundary.node().getCluster(),
                    boundary.node().getTraitSet(),
                    producerInput,
                    distribution,
                    partitionCount);
        }

        private void addOutputStage(int computeStageId) {
            MutableStage compute = stages.get(computeStageId);
            RelNode computeRoot = compute.plan;
            int outputStageId = createStage(
                    computeRoot, SINGLE_PARALLELISM, "OUTPUT");
            String exchangeId = exchangeId(computeStageId, outputStageId);
            PangrovaExchange producer = new PangrovaExchange(
                    computeRoot.getCluster(),
                    computeRoot.getTraitSet(),
                    computeRoot,
                    PangrovaDistribution.SINGLETON,
                    SINGLE_PARALLELISM);
            compute.plan = producer;
            addTransfer(PangrovaDistribution.SINGLETON, exchangeId,
                    computeStageId, outputStageId, SINGLE_PARALLELISM);
            RelNode exchangeInput = new PangrovaExchangeInput(
                    compute.plan.getCluster(),
                    compute.plan.getTraitSet(),
                    compute.plan.getRowType(),
                    new PangrovaExchangeInput.Specification(
                            "exchange-input-" + exchangeId,
                            exchangeId,
                            computeStageId,
                            outputStageId,
                            PangrovaDistribution.SINGLETON,
                            SINGLE_PARALLELISM,
                            EXCHANGE_SERDE,
                            true),
                    new PlanFragment(computeRoot, 0, 0).resultColumnModels());
            setPlan(outputStageId, finalReducer(computeRoot, exchangeInput));
        }

        /** Native reapplies Top-K after the singleton boundary to globally order task-local candidates. */
        private static RelNode finalReducer(RelNode computeRoot, RelNode exchangeInput) {
            if (computeRoot instanceof Sort sort
                    && sort.fetch != null
                    && (sort.offset == null || RexLiteral.intValue(sort.offset) == 0)) {
                return sort.copy(
                        sort.getTraitSet(),
                        exchangeInput,
                        sort.getCollation(),
                        sort.offset,
                        sort.fetch);
            }
            return exchangeInput;
        }

        private void addTransfer(
                PangrovaDistribution distribution,
                String exchangeId,
                int upstreamStageId,
                int downstreamStageId,
                int partitionCount) {
            dependencies.computeIfAbsent(
                    downstreamStageId, ignored -> new ArrayList<>()).add(upstreamStageId);
            transfers.add(new StageTransfer(
                    upstreamStageId,
                    downstreamStageId,
                    toShuffleType(distribution),
                    distribution.keys(),
                    exchangeId,
                    partitionCount,
                    EXCHANGE_SERDE,
                    true));
        }

        private int resolveStageParallelism(RelNode root) {
            List<ExchangeBoundary> boundaries = new ArrayList<>();
            collectDirectBoundaries(root, boundaries);
            // A splitless local source is replicated verbatim by every task.
            // Keep VALUES and Native GENERATE_SERIES on exactly one producer;
            // an override must not multiply rows or provider calls.
            if (containsDirectLocalSourceLeaf(root)) {
                return SINGLE_PARALLELISM;
            }
            // A join can run in parallel only when each input has a proven
            // compatible exchange contract. Merely having an exchange elsewhere
            // in the stage does not co-locate matching rows.
            if (containsJoin(root) && (boundaries.isEmpty()
                    || containsDirectTableScan(root)
                    || !hasCompatibleJoinExchanges(root))) {
                return SINGLE_PARALLELISM;
            }
            if (boundaries.stream().anyMatch(FragmentContext::isSingleton)) {
                return SINGLE_PARALLELISM;
            }
            if (sessionParallelismOverride > 0) {
                return Math.min(sessionParallelismOverride, maxParallelism);
            }
            if (boundaries.isEmpty()) {
                return computeDynamicParallelism(root);
            }
            int estimated = boundaries.stream()
                    .filter(boundary -> boundary.distribution().type()
                            != DistributionType.BROADCAST)
                    .mapToInt(boundary -> computeDynamicParallelism(boundary.input()))
                    .max()
                    .orElseGet(() -> computeDynamicParallelism(root));
            // Explicit time-bucket ASOF is useful even for one immutable source file.
            // The source scan stays once; only the actual matched buckets are distributed.
            return hasTemporalHaloMatch(root) ? Math.max(2, estimated) : estimated;
        }

        private static boolean hasTemporalHaloMatch(RelNode node) {
            if (exchangeBoundary(node) != null) return false;
            if (node instanceof LogicalAsofJoin join) {
                var observation = exchangeBoundary(join.getRight());
                return observation != null && containsTemporalHaloSeries(observation.input());
            }
            return node.getInputs().stream().anyMatch(FragmentContext::hasTemporalHaloMatch);
        }

        private static boolean containsTemporalHaloSeries(RelNode node) {
            if (exchangeBoundary(node) != null) return false;
            return node instanceof TemporalHaloSeries
                    || node.getInputs().stream().anyMatch(FragmentContext::containsTemporalHaloSeries);
        }

        private static boolean hasOnlyLocalSourceLeaves(RelNode node) {
            if (exchangeBoundary(node) != null) {
                return false;
            }
            if (node.getInputs().isEmpty()) {
                return node instanceof Values || GenerateSeriesRelDetail.invocation(node).isPresent();
            }
            return node.getInputs().stream()
                    .allMatch(FragmentContext::hasOnlyLocalSourceLeaves);
        }

        /** A local source in a mixed stage also runs once, while exchange inputs are separate stages. */
        private static boolean containsDirectLocalSourceLeaf(RelNode node) {
            // Correlated series is a unary operator. Only its input owns splits.
            if (node instanceof LogicalCorrelate correlate && isLateralSeries(correlate)) {
                return containsDirectLocalSourceLeaf(correlate.getLeft());
            }
            if (exchangeBoundary(node) != null) {
                return false;
            }
            if (node.getInputs().isEmpty()) {
                return hasOnlyLocalSourceLeaves(node);
            }
            return node.getInputs().stream()
                    .anyMatch(FragmentContext::containsDirectLocalSourceLeaf);
        }

        private static boolean containsJoin(RelNode node) {
            if (exchangeBoundary(node) != null) {
                return false;
            }
            if (node instanceof Join) {
                return true;
            }
            return node.getInputs().stream().anyMatch(FragmentContext::containsJoin);
        }

        private static boolean hasCompatibleJoinExchanges(RelNode node) {
            if (exchangeBoundary(node) != null) {
                return true;
            }
            if (node instanceof Join join) {
                ExchangeBoundary left = exchangeBoundary(join.getLeft());
                ExchangeBoundary right = exchangeBoundary(join.getRight());
                if (left == null || right == null) {
                    return false;
                }
                PangrovaDistribution leftDist = left.distribution();
                PangrovaDistribution rightDist = right.distribution();
                if (rightDist.type() == DistributionType.BROADCAST) {
                    // Unmatched build-side rows would be emitted on every task.
                    JoinRelType joinType = join.getJoinType();
                    return leftDist.type() != DistributionType.BROADCAST
                            && (joinType == JoinRelType.INNER || joinType == JoinRelType.LEFT
                                    || joinType == JoinRelType.SEMI || joinType == JoinRelType.ANTI);
                }
                var keys = join.analyzeCondition();
                return leftDist.type() == DistributionType.HASH
                        && rightDist.type() == DistributionType.HASH
                        && !keys.leftKeys.isEmpty()
                        && leftDist.keys().equals(keys.leftKeys)
                        && rightDist.keys().equals(keys.rightKeys);
            }
            return node.getInputs().stream().allMatch(FragmentContext::hasCompatibleJoinExchanges);
        }

        /** A scan without an exchange is not partitioned by a downstream join key. */
        private static boolean containsDirectTableScan(RelNode node) {
            if (exchangeBoundary(node) != null) {
                return false;
            }
            if (node instanceof TableScan) {
                return true;
            }
            return node.getInputs().stream().anyMatch(FragmentContext::containsDirectTableScan);
        }

        private static boolean isSingleton(ExchangeBoundary boundary) {
            return boundary.distribution().type() == DistributionType.SINGLETON;
        }

        private void collectDirectBoundaries(
                RelNode node,
                List<ExchangeBoundary> boundaries) {
            ExchangeBoundary boundary = exchangeBoundary(node);
            if (boundary != null) {
                boundaries.add(boundary);
                return;
            }
            for (RelNode input : node.getInputs()) {
                collectDirectBoundaries(input, boundaries);
            }
        }

        private int computeDynamicParallelism(RelNode node) {
            return FragmentSourceParallelism.resolve(node, bytesPerPartition,
                    maxParallelism, DEFAULT_PARALLELISM);
        }

        private int createStage(RelNode plan, int parallelism, String taskType) {
            int stageId = nextStageId++;
            stages.put(stageId, new MutableStage(
                    stageId, plan, parallelism, taskType));
            return stageId;
        }

        private void setPlan(int stageId, RelNode plan) {
            MutableStage stage = stages.get(stageId);
            if (stage == null) {
                throw new IllegalStateException("Stage not found: " + stageId);
            }
            stage.plan = plan;
        }

        private FragmentedPlan build() {
            List<PlanStage> planStages = stages.values().stream()
                    .sorted(Comparator.comparingInt(stage -> stage.id))
                    .map(FragmentContext::immutableStage)
                    .toList();
            Map<Integer, List<Integer>> immutableDependencies = new LinkedHashMap<>();
            dependencies.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .forEach(entry -> immutableDependencies.put(
                            entry.getKey(), List.copyOf(entry.getValue())));
            List<StageRuntimeFilter> filters = runtimeFilters.isEmpty() ? List.of() : runtimeFilters.stream()
                    .filter(candidate -> countPhysicalScans(stages.get(candidate.probeStageId()).plan) == 1)
                    .filter(candidate -> immutableDependencies.getOrDefault(candidate.probeStageId(), List.of())
                            .stream().allMatch(upstream -> upstream == candidate.buildStageId()))
                    .toList();
            return new FragmentedPlan(planStages, transfers, immutableDependencies, filters);
        }

        private Optional<StageRuntimeFilter> eligibleRuntimeFilter(Join join) {
            if (!(join.getRight() instanceof PangrovaExchangeInput build)) {
                return Optional.empty();
            }
            RelNode probeInput = join.getLeft();
            int buildStage = build.upstreamStageId();
            if (dependencies.containsKey(buildStage)) return Optional.empty();
            int probeStage = probeInput instanceof PangrovaExchangeInput exchange
                    ? exchange.upstreamStageId() : build.downstreamStageId();
            if (probeInput instanceof PangrovaExchangeInput) {
                if (dependencies.containsKey(probeStage)
                        || !(stages.get(probeStage).plan instanceof PangrovaExchange producer)) {
                    return Optional.empty();
                }
                probeInput = producer.getInput();
            } else if (!List.of(buildStage).equals(dependencies.get(build.downstreamStageId()))) {
                return Optional.empty();
            }
            var keys = eligibleRuntimeFilterKeys(join, probeInput, MAX_BUILD_KEY_COLUMNS);
            if (keys.isEmpty()) return Optional.empty();
            var probeRead = keys.get(0).probe().read();
            return Optional.of(new StageRuntimeFilter(buildStage, build.exchangeId(), probeStage, probeRead,
                    keys.stream().map(key -> new StageRuntimeFilter.ProbeKey(
                            key.buildOrdinal(), key.probe().fieldId(), key.probe().name())).toList()));
        }

        private RelNode materializeJoinInputs(LogicalJoin join) {
            if (supportsBroadcastExchange) {
                RelNode broadcast = materializeSelectiveBuild(join);
                if (broadcast != join) return broadcast;
            }
            var keys = join.analyzeCondition();
            if (maxParallelism <= SINGLE_PARALLELISM || sessionParallelismOverride == SINGLE_PARALLELISM
                    || !PartitionLocalPlanInspector.isIndependent(join.getLeft())
                    || !PartitionLocalPlanInspector.isIndependent(join.getRight())
                    || !PartitionLocalPlanInspector.supportsHashPartitioning(join, keys)
                    || !hasParallelJoinInput(join)) {
                return join;
            }

            return materializeHashJoin(join, join.getRight());
        }

        private RelNode materializeTemporalInputs(LogicalAsofJoin join) {
            var left = join.getLeft();
            var right = join.getRight();
            var keys = join.analyzeCondition();
            var halo = TemporalHaloPlanning.explicit(join);
            boolean compatible = liveRead && maxParallelism > SINGLE_PARALLELISM
                    && sessionParallelismOverride != SINGLE_PARALLELISM
                    && (halo.isPresent() || hasParallelJoinInput(join))
                    && !hasOnlyLocalSourceLeaves(left) && !hasOnlyLocalSourceLeaves(right)
                    && PartitionLocalPlanInspector.isIndependent(left)
                    && PartitionLocalPlanInspector.isIndependent(right)
                    && PartitionLocalPlanInspector.supportsTemporalHashPartitioning(join, keys);
            if (halo.isPresent()) {
                if (!compatible) {
                    throw new IllegalArgumentException("ASOF time buckets require original distributed HASH inputs");
                }
                var expanded = TemporalHaloPlanning.expand(join, halo.orElseThrow());
                var match = expanded.match();
                var expandedKeys = match.analyzeCondition();
                var partitioned = match.copy(match.getTraitSet(), List.of(
                        enforceDistribution(match.getLeft(), PangrovaDistribution.hash(expandedKeys.leftKeys)),
                        enforceDistribution(match.getRight(), PangrovaDistribution.hash(expandedKeys.rightKeys))));
                return expanded.project(partitioned);
            }
            if (compatible) {
                // Both exact group-key lists are hashed into the same downstream owner count.
                // Never broadcast an observation or split a single temporal group by time here.
                return join.copy(join.getTraitSet(), List.of(
                        enforceDistribution(left, PangrovaDistribution.hash(keys.leftKeys)),
                        enforceDistribution(right, PangrovaDistribution.hash(keys.rightKeys))));
            }
            return join.copy(join.getTraitSet(), List.of(
                    hasOnlyLocalSourceLeaves(left) ? left
                            : enforceDistribution(left, PangrovaDistribution.SINGLETON),
                    hasOnlyLocalSourceLeaves(right) ? right
                            : enforceDistribution(right, PangrovaDistribution.SINGLETON)));
        }

        private static RelNode materializeHashJoin(Join join, RelNode buildInput) {
            var keys = join.analyzeCondition();
            RelNode left = enforceDistribution(join.getLeft(), PangrovaDistribution.hash(keys.leftKeys));
            RelNode right = enforceDistribution(buildInput, PangrovaDistribution.hash(keys.rightKeys));
            return new PangrovaHashJoin(new HashJoinConfig(join.getCluster(), join.getTraitSet(), left, right,
                    join.getCondition(), join.getVariablesSet(), join.getJoinType()));
        }

        private boolean hasParallelJoinInput(Join join) {
            return sessionParallelismOverride > SINGLE_PARALLELISM
                    || join.getInputs().stream().anyMatch(input -> FragmentSourceParallelism.resolve(
                            input, bytesPerPartition, maxParallelism, SINGLE_PARALLELISM) > SINGLE_PARALLELISM);
        }

        private static RelNode materializeSelectiveBuild(LogicalJoin join) {
            var keys = eligibleRuntimeFilterKeys(join, join.getLeft(), 1);
            if (keys.isEmpty()) return join;
            var probe = keys.get(0).probe();
            if (!StageRuntimeFilter.enoughProbeWork(probe.read().statistics())) return join;

            var build = directBuildRead(join.getRight()).orElse(null);
            if (build == null || build.sourceIdentity().equals(probe.read().sourceIdentity())) return join;
            var size = build.statistics();
            long maxBytes = 8L * 1024 * 1024;
            if (size.rowCount() < 0 || size.rowCount() > StageRuntimeFilter.MAX_BUILD_ROWS
                    || size.dataSize() < 0 || size.dataSize() > maxBytes
                    || size.rowCount() > probe.read().statistics().rowCount() / 4) {
                return join;
            }
            RelNode exchange = enforceDistribution(join.getRight(), PangrovaDistribution.BROADCAST);
            return new PangrovaBroadcastJoin(new BroadcastJoinConfig(join.getCluster(), join.getTraitSet(),
                    join.getLeft(), exchange, join.getCondition(), join.getVariablesSet(), join.getJoinType()));
        }

        private static Optional<org.pangrova.connector.api.metadata.table.ConnectorReadSelection> directBuildRead(
                RelNode node) {
            if (node instanceof Project project
                    && project.getProjects().stream().allMatch(RexInputRef.class::isInstance)) {
                return directBuildRead(project.getInput());
            }
            if (node instanceof Filter filter) return directBuildRead(filter.getInput());
            return node instanceof TableScan scan ? selectedRead(scan) : Optional.empty();
        }

        private static List<RuntimeFilterKey> eligibleRuntimeFilterKeys(Join join, RelNode probeInput, int limit) {
            if (join.getJoinType() != JoinRelType.INNER || !join.getVariablesSet().isEmpty()) {
                return List.of();
            }
            int leftCount = join.getLeft().getRowType().getFieldCount();
            var keys = new ArrayList<RuntimeFilterKey>(limit);
            for (var conjunct : RelOptUtil.conjunctions(join.getCondition())) {
                if (!(conjunct instanceof RexCall equality)
                        || equality.getKind() != SqlKind.EQUALS
                        || !(equality.operands.get(0) instanceof RexInputRef first)
                        || !(equality.operands.get(1) instanceof RexInputRef second)) {
                    continue;
                }
                SqlTypeName type = first.getType().getSqlTypeName();
                if (!SqlTypeName.INT_TYPES.contains(type)
                        || second.getType().getSqlTypeName() != type) {
                    continue;
                }
                int probeOrdinal = Math.min(first.getIndex(), second.getIndex());
                int buildOrdinal = Math.max(first.getIndex(), second.getIndex()) - leftCount;
                if (probeOrdinal < leftCount && buildOrdinal >= 0) {
                    var probe = directProbeColumn(probeInput, probeOrdinal, type).orElse(null);
                    if (probe != null && keys.stream().noneMatch(key -> key.probe().fieldId() == probe.fieldId())) {
                        keys.add(new RuntimeFilterKey(buildOrdinal, probe));
                        if (keys.size() == limit) break;
                    }
                }
            }
            return keys;
        }

        private record RuntimeFilterKey(int buildOrdinal, ProbeColumn probe) {}

        private static int countPhysicalScans(RelNode node) {
            if (node instanceof TableScan) return 1;
            int count = 0;
            for (RelNode input : node.getInputs()) {
                count += countPhysicalScans(input);
                if (count > 1) break;
            }
            return count;
        }

        private record ProbeColumn(org.pangrova.connector.api.metadata.table.ConnectorReadSelection read,
                                   int fieldId, String name) {}

        private static Optional<ProbeColumn> directProbeColumn(RelNode node, int ordinal, SqlTypeName type) {
            if (node instanceof Project project && project.getProjects().get(ordinal) instanceof RexInputRef ref) {
                return directProbeColumn(project.getInput(), ref.getIndex(), type);
            }
            if (node instanceof Filter filter) return directProbeColumn(filter.getInput(), ordinal, type);
            if (!(node instanceof TableScan scan)
                    || scan.getRowType().getFieldList().get(ordinal).getType().getSqlTypeName() != type) {
                return Optional.empty();
            }
            String name = scan.getRowType().getFieldNames().get(ordinal);
            return selectedRead(scan)
                    .filter(read -> read.snapshotId().isPresent() && read.handle().incrementalRange().isEmpty())
                    .flatMap(read -> read.schemaIdentity()
                            .filter(schema -> {
                                String format = schema.tableIdentity().format();
                                return ConnectorFormat.ICEBERG.formatName().equals(format)
                                        || ConnectorFormat.PAIMON.formatName().equals(format);
                            })
                            .stream().flatMap(schema -> schema.fields().stream())
                            .filter(field -> field.name().equals(name))
                            .findFirst().map(field -> new ProbeColumn(read, field.fieldId().orElseThrow(), name)));
        }

        private static Optional<org.pangrova.connector.api.metadata.table.ConnectorReadSelection> selectedRead(
                TableScan scan) {
            var table = PlanTable.require(scan).unwrap(MetadataResolvedTable.class);
            return table == null ? Optional.empty() : table.selectedReadBinding();
        }

        private static PlanStage immutableStage(MutableStage stage) {
            PlanFragment fragment = new PlanFragment(
                    stage.plan,
                    PlanFragment.estimateBytes(stage.plan),
                    PlanFragment.estimateRows(stage.plan));
            return new PlanStage(
                    stage.id, fragment, stage.parallelism, stage.taskType);
        }

        private static ExchangeBoundary exchangeBoundary(RelNode node) {
            if (node instanceof PangrovaExchange exchange) {
                return new ExchangeBoundary(
                        node, exchange.getInput(), exchange.targetDistribution());
            }
            if (node instanceof Exchange exchange) {
                return new ExchangeBoundary(
                        node, exchange.getInput(), mapDistribution(exchange.getDistribution()));
            }
            return null;
        }

        private static PangrovaDistribution mapDistribution(RelDistribution distribution) {
            return switch (distribution.getType()) {
                case HASH_DISTRIBUTED -> PangrovaDistribution.hash(
                        distribution.getKeys().stream().map(Integer::valueOf).toList());
                case BROADCAST_DISTRIBUTED -> PangrovaDistribution.BROADCAST;
                case RANDOM_DISTRIBUTED, ROUND_ROBIN_DISTRIBUTED ->
                    PangrovaDistribution.ROUND_ROBIN;
                case SINGLETON -> PangrovaDistribution.SINGLETON;
                case RANGE_DISTRIBUTED -> throw new IllegalArgumentException(
                        "Range exchange requires typed partition bounds");
                case ANY -> throw new IllegalArgumentException(
                        "ANY distribution cannot materialize an exchange");
            };
        }

        private static void validateMaterializedDistribution(
                PangrovaDistribution distribution) {
            if (distribution.type() == DistributionType.ANY) {
                throw new IllegalArgumentException(
                        "ANY distribution cannot materialize an exchange");
            }
            if (distribution.type() == DistributionType.HASH
                    && distribution.keys().isEmpty()) {
                throw new IllegalArgumentException(
                        "Hash exchange requires at least one partition key");
            }
        }

        private static String exchangeId(int upstreamStageId, int downstreamStageId) {
            return "exchange-" + upstreamStageId + "-to-" + downstreamStageId;
        }
    }

    private record ExchangeBoundary(
            RelNode node,
            RelNode input,
            PangrovaDistribution distribution) {}

    private static final class MutableStage {
        private final int id;
        private final int parallelism;
        private RelNode plan;
        private String taskType;

        private MutableStage(
                int id,
                RelNode plan,
                int parallelism,
                String taskType) {
            this.id = id;
            this.plan = plan;
            this.parallelism = parallelism;
            this.taskType = taskType;
        }
    }
}
