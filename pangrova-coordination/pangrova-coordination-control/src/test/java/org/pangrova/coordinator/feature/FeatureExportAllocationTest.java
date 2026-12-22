package org.pangrova.coordinator.feature;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.protocol.substrait.IndependentUnionInputs;
import com.google.protobuf.Any;
import io.substrait.proto.ExchangeRel;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.SetRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.substrait.CompiledScanSchemas;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.planner.analysis.StageTransfer;
import org.pangrova.planner.enums.ShuffleType;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.BatchSerde;
import org.pangrova.protocol.v2.ExchangeDistribution;
import org.pangrova.protocol.v2.ExchangeInputDetail;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN;

class FeatureExportAllocationTest {
    private static final String SOURCE = "lake.raw.source";

    @Test
    void weightedManifestPartitionsKeepCompilerTopologyAndFreezeExactPages() {
        var graph = graph(2);
        var heavy = partition("z-large", 30_000_000);
        var medium = partition("b-medium", 20_000_000);
        var small1 = partition("a-small", 200);
        var small2 = partition("c-small", 100);
        var splits = List.of(small1, medium, heavy, small2);
        var allocation = FeatureExportStageGraph.fixedAllocation(graph, SOURCE, splits);
        assertThat(allocation.pages(0)).containsExactly(List.of(heavy), List.of(medium, small1, small2));
        var reordered = FeatureExportStageGraph.fixedAllocation(graph, SOURCE, List.of(small2, heavy, medium, small1));
        assertThat(reordered.pages(0)).isEqualTo(allocation.pages(0));
        assertThat(reordered.sha256()).isEqualTo(allocation.sha256());

        var terminal = TabularExportPlanBuilder.build(graph.stages().get(0).serializedPlan().planBytes());
        var sink = OperatorBinding.newBuilder().setPlanNodeId(terminal.planNodeId())
                .setCapability(terminal.capability()).build();
        var prepared = FeatureExportStageGraph.prepare(graph, "job", SOURCE, splits, sink, 2,
                Optional.empty(), Optional.of(allocation));
        assertThat(prepared.graph().stages().get(0).parallelism()).isEqualTo(2);
        assertThat(prepared.pages()).hasSize(2);
        assertThat(prepared.pages().get(0).splits()).isEqualTo(allocation.pages(0).get(0));
        assertThat(prepared.pages().get(1).splits()).isEqualTo(allocation.pages(0).get(1));
    }

    @Test
    void exactAllocationDigestChangesWithPhysicalManifestOrTopology() {
        var graph = graph(2);
        var splits = List.of(partition("x", 100), partition("y", 200));
        var allocation = FeatureExportStageGraph.fixedAllocation(graph, SOURCE, splits);
        var changed = FeatureExportStageGraph.fixedAllocation(graph, SOURCE,
                List.of(partition("x", 101), splits.get(1)));
        assertThat(changed.sha256()).isNotEqualTo(allocation.sha256());
        var topologyChanged = FeatureExportStageGraph.fixedAllocation(graph(3), SOURCE, splits);
        assertThat(topologyChanged.sha256()).isNotEqualTo(allocation.sha256());
        assertThat(topologyChanged.pages(0)).hasSize(3);
        assertThat(FeatureExportStageGraph.fixedAllocation(graph, SOURCE, List.of()).pages(0))
                .containsExactly(List.of(), List.of());
    }

    @Test
    void mixedSourceUnionKeepsExactStageLocalScansEvenWithIncomingExchange() {
        String rightSource = "lake.raw.other";
        var graph = vectorGraph(rightSource);
        var left = List.of(partition("left-large", 1_000_000), partition("left-small", 100));
        var right = List.of(partition(rightSource, "right", 200));
        var source = Map.of(SOURCE, left, rightSource, right);
        var allocation = FeatureExportStageGraph.fixedAllocation(graph, source);
        assertThat(allocation.pages(1).stream().flatMap(List::stream))
                .containsExactlyInAnyOrderElementsOf(left);
        // The terminal stage has an incoming exchange *and* an independent local scan.
        assertThat(allocation.pages(0)).containsExactly(right);
        assertThat(FeatureExportStageGraph.fixedAllocation(graph,
                Map.of(rightSource, right, SOURCE, List.of(left.get(1), left.get(0)))).sha256())
                .isEqualTo(allocation.sha256());
        var terminal = TabularExportPlanBuilder.build(graph.stages().get(0).serializedPlan().planBytes());
        var sink = OperatorBinding.newBuilder().setPlanNodeId(terminal.planNodeId())
                .setCapability(terminal.capability()).build();
        var prepared = FeatureExportStageGraph.prepare(graph, "vector-job", source, sink, 2,
                Optional.empty(), Optional.of(allocation));
        assertThat(prepared.pages().stream().filter(page -> page.stageId() == 0).flatMap(page -> page.splits().stream()))
                .containsExactlyElementsOf(right);
        assertThat(prepared.pages().stream().filter(page -> page.stageId() == 1).flatMap(page -> page.splits().stream()))
                .containsExactlyInAnyOrderElementsOf(left);
        assertThat(prepared.graph().exchanges()).hasSize(1);
        long sourceBudget = 8L * 1024 * 1024;
        var configured = FeatureExportStageGraph.prepare(graph, "vector-job", source, sink, 2,
                Optional.empty(), Optional.of(allocation), sourceBudget);
        assertThat(configured.graph().requireStage(1).exactSourceReadBytesPerTask()).isEqualTo(sourceBudget);
        assertThat(configured.graph().requireStage(0).exactSourceReadBytesPerTask()).isZero();
        assertThat(configured.graph().requireStage(1).planSha256())
                .isEqualTo(prepared.graph().requireStage(1).planSha256());
        assertThat(configured.pages()).isEqualTo(prepared.pages());
        assertThat(prepared.graph().requireStage(1).exactSourceReadBytesPerTask()).isZero();
    }

    @Test
    void retainedOccurrenceEvidenceUsesActualCompiledStageReads() {
        String right = "lake.raw.other";
        var graph = vectorGraph(right);
        var relation = new AuthorizedRelation(graph.stages().get(0).serializedPlan().planBytes(), List.of(),
                List.of("label"), List.of("BIGINT"), "compiled", false,
                Map.of(SOURCE, schema().toByteArray(), right, schema().toByteArray()), Map.of(), graph);
        RetainedTrainingExportSources.requireStageOccurrences(relation, Set.of(SOURCE, right));
        assertThat(CompiledScanSchemas.occurrences(graph.stages().get(0).serializedPlan().planBytes()))
                .extracting(CompiledScanSchemas.ReadOccurrence::sourceId).containsExactly(right);
        assertThat(CompiledScanSchemas.occurrences(graph.stages().get(1).serializedPlan().planBytes()))
                .extracting(CompiledScanSchemas.ReadOccurrence::sourceId).containsExactly(SOURCE);
        var differentSchema = new AuthorizedRelation(relation.planBytes(), relation.sources(), relation.outputNames(),
                relation.outputTypeNames(), relation.effectivePlanDigest(), relation.splitIndependent(),
                Map.of(SOURCE, schema().toByteArray(), right, schema().toBuilder().setNames(0, "other")
                        .build().toByteArray()), relation.observedPolicies(), graph);
        assertThatThrownBy(() -> RetainedTrainingExportSources.requireStageOccurrences(differentSchema,
                Set.of(SOURCE, right))).hasMessageContaining("selected source schema");
    }

    @Test
    void actualCompilerPreservesEveryNamedReadWithoutInventingIndependentInputAllocations() {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.plus().add("lake", new AbstractSchema()).add("raw", new AbstractSchema());
        var table = new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT).add("value", SqlTypeName.VARCHAR).build();
            }
        };
        schema.add("source", table);
        schema.add("other", table);
        var planner = new PangrovaPlanner(root, List.of("lake", "raw"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var queries = Map.of(
                "SELECT id FROM lake.raw.source", List.of(SOURCE),
                "SELECT a.id AS lhs,b.id AS rhs FROM lake.raw.source a JOIN lake.raw.other b ON a.id=b.id",
                List.of(SOURCE, "lake.raw.other"),
                "SELECT id FROM lake.raw.source UNION ALL SELECT id FROM lake.raw.other",
                List.of(SOURCE, "lake.raw.other"),
                "SELECT a.id AS lhs,b.id AS rhs FROM lake.raw.source a JOIN lake.raw.source b ON a.id=b.id",
                List.of(SOURCE, SOURCE),
                "SELECT id FROM lake.raw.source UNION ALL SELECT id FROM lake.raw.source", List.of(SOURCE, SOURCE),
                "SELECT a.value,COUNT(b.id) AS n FROM lake.raw.source a JOIN lake.raw.other b ON a.id=b.id "
                        + "GROUP BY a.value", List.of(SOURCE, "lake.raw.other"));
        queries.forEach((query, expected) -> {
            var plan = planner.plan(query).toPlannedQuery();
            byte[] bytes = plan.serializeValidated(compiler);
            var schemas = CompiledScanSchemas.extract(bytes);
            for (int parallelism : List.of(0, 1)) {
                var graph = plan.serializeAuthorizedStageGraph(compiler, parallelism);
                var relation = new AuthorizedRelation(bytes, plan.splitSources(), plan.columnNames(),
                        plan.queryOutputColumnTypeNames(), plan.effectivePlanDigest(), plan.isSplitIndependent(),
                        schemas, Map.of(), graph);
                RetainedTrainingExportSources.requireStageOccurrences(relation, Set.copyOf(expected));
                assertThat(graph.stages().stream().flatMap(stage -> CompiledScanSchemas.occurrences(
                        stage.serializedPlan().planBytes()).stream()).map(CompiledScanSchemas.ReadOccurrence::sourceId))
                        .containsExactlyInAnyOrderElementsOf(expected);
                assertThat(relation.sources()).hasSize(Set.copyOf(expected).size());
                requireOriginalAllocation(graph, Set.copyOf(expected));
            }
        });
    }

    @Test
    void groupedUnionAllocatesTheCompleteProtectedShuffleProducer() throws Exception {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.plus().add("lake", new AbstractSchema()).add("raw", new AbstractSchema());
        var table = new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT).add("label", SqlTypeName.VARCHAR).build();
            }
        };
        schema.add("source", table);
        schema.add("other", table);
        var planner = new PangrovaPlanner(root, List.of("lake", "raw"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var planned = planner.plan("SELECT id FROM (SELECT id FROM lake.raw.source "
                + "UNION ALL SELECT id FROM lake.raw.other) AS combined GROUP BY id").toPlannedQuery();
        var graph = planned.serializeAuthorizedStageGraph(compiler, 4);
        assertThat(graph.transfers()).hasSize(1);
        var edge = graph.transfers().get(0);
        assertThat(edge.shuffleType()).isEqualTo(ShuffleType.HASH);
        var producer = graph.stages().stream().filter(stage -> stage.stageId() == edge.upstreamStageId())
                .findFirst().orElseThrow();
        var bytes = producer.serializedPlan().planBytes();
        var ids = Set.of(SOURCE, "lake.raw.other");
        assertThat(IndependentUnionInputs.prove(bytes, ids)).isEmpty();
        assertThatThrownBy(() -> IndependentUnionInputs.branchPlans(bytes, ids))
                .hasMessage("Physical source pages require a proven independent union");
        assertThat(IndependentUnionInputs.proveAllocation(bytes, Set.of(SOURCE))).isEmpty();
        var changed = Plan.parseFrom(bytes).toBuilder();
        changed.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getExchangeBuilder()
                .getCommonBuilder().getEmitBuilder().addOutputMapping(0);
        assertThat(IndependentUnionInputs.proveAllocation(changed.build().toByteArray(), ids)).isEmpty();
        var left = partition(SOURCE, "left-0", 12);
        var right = partition("lake.raw.other", "right-0", 8);
        var allocation = FeatureExportStageGraph.fixedAllocation(graph,
                Map.of(SOURCE, List.of(left), "lake.raw.other", List.of(right)));
        assertThat(allocation.pages(edge.upstreamStageId())).hasSize(4);
        assertThat(allocation.pages(edge.downstreamStageId())).allSatisfy(page -> assertThat(page).isEmpty());
        assertThat(producer.serializedPlan().planBytes()).isEqualTo(bytes);
        assertThat(allocation.pages(edge.upstreamStageId()).stream().flatMap(List::stream))
                .containsExactlyInAnyOrder(left, right);
    }

    @Test
    void independentUnionAllocatesTheActualProtectedFourPartitionPlan() {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.plus().add("lake", new AbstractSchema()).add("raw", new AbstractSchema());
        var table = new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return factory.builder().add("id", SqlTypeName.BIGINT).add("label", SqlTypeName.VARCHAR).build();
            }
        };
        schema.add("source", table);
        schema.add("other", table);
        var planner = new PangrovaPlanner(root, List.of("lake", "raw"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var planned = planner.plan("SELECT id FROM lake.raw.source UNION ALL SELECT id FROM lake.raw.other")
                .toPlannedQuery();
        var graph = planned.serializeAuthorizedStageGraph(compiler, 4);
        assertThat(graph.stages()).hasSize(1);
        var stage = graph.stages().get(0);
        assertThat(stage.parallelism()).isEqualTo(4);
        String right = "lake.raw.other";
        var sourceIds = Set.of(SOURCE, right);
        var branches = IndependentUnionInputs.prove(stage.serializedPlan().planBytes(), sourceIds).orElseThrow();
        assertThat(branches).extracting(IndependentUnionInputs.Branch::ordinal).containsExactly(0, 1);
        assertThat(branches).extracting(IndependentUnionInputs.Branch::sourceId).containsExactly(SOURCE, right);
        // The physical member path specializes this exact compiler output, not freshly authored SQL.
        assertSelectedBranchesPreserveOriginalWire(stage.serializedPlan().planBytes(), sourceIds);
        var leftSplits = List.of(partition(SOURCE, "left-0", 1200), partition(SOURCE, "left-1", 60));
        var rightSplits = List.of(partition(right, "right-0", 300), partition(right, "right-1", 40));
        var allocations = Map.of(SOURCE, leftSplits, right, rightSplits);
        var allocation = FeatureExportStageGraph.fixedAllocation(graph, allocations);
        assertThat(allocation.pages(stage.stageId())).hasSize(4);
        assertThat(allocation.pages(stage.stageId()).stream().flatMap(List::stream))
                .containsExactlyInAnyOrderElementsOf(List.of(
                        leftSplits.get(0), leftSplits.get(1), rightSplits.get(0), rightSplits.get(1)));
        var export = TabularExportPlanBuilder.build(stage.serializedPlan().planBytes());
        var binding = OperatorBinding.newBuilder().setPlanNodeId(export.planNodeId())
                .setCapability(export.capability()).build();
        var prepared = FeatureExportStageGraph.prepare(graph, "independent-union", allocations,
                binding, 2, Optional.empty(), Optional.of(allocation));
        assertThat(prepared.graph().stages().get(0).parallelism()).isEqualTo(4);
        assertThat(prepared.pages()).hasSize(4);
        assertThat(prepared.pages().stream().flatMap(page -> page.splits().stream()))
                .containsExactlyInAnyOrderElementsOf(List.of(
                        leftSplits.get(0), leftSplits.get(1), rightSplits.get(0), rightSplits.get(1)));
        assertThat(CompiledScanSchemas.occurrences(export.planBytes()))
                .extracting(CompiledScanSchemas.ReadOccurrence::sourceId).containsExactly(SOURCE, right);
        assertThat(FeatureExportStageGraph.fixedAllocation(graph,
                Map.of(right, List.of(rightSplits.get(1), rightSplits.get(0)),
                        SOURCE, List.of(leftSplits.get(1), leftSplits.get(0)))).sha256())
                .isEqualTo(allocation.sha256());
    }

    @Test
    void selectedPhysicalBranchPreservesAllSixteenOriginalOccurrenceAndPageKeys() throws Exception {
        var sources = IntStream.range(0, 16).mapToObj(i -> "lake.raw.branch_" + i).toList();
        var plan = physicalUnion(sources, false);
        assertSelectedBranchesPreserveOriginalWire(plan, Set.copyOf(sources));
    }

    @Test
    void selectedPhysicalBranchStillRejectsAnUnselectedSchemaBeforeResolvingTheOrdinal() {
        var sources = List.of("lake.raw.selected", "lake.raw.unselected");
        var inconsistent = physicalUnion(sources, true);
        var cohort = Set.copyOf(sources);
        assertThat(IndependentUnionInputs.prove(inconsistent, cohort).orElseThrow()).hasSize(2);
        assertThatThrownBy(() -> IndependentUnionInputs.branchPlans(inconsistent, cohort))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Independent physical branch must preserve the union output schema");
        for (int selected : List.of(0, 2)) {
            // A nullable first branch agrees with the root. The later required branch must still be checked,
            // even when selecting the valid first branch or requesting an ordinal outside the proven cohort.
            assertThatThrownBy(() -> IndependentUnionInputs.branchPlan(inconsistent, cohort, selected))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Independent physical branch must preserve the union output schema");
        }
        assertThatThrownBy(() -> IndependentUnionInputs.branchPlan(inconsistent, Set.of(sources.get(0)), 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Physical source pages require a proven independent union");
    }

    @Test
    void independentlyCompiledPhysicalUnionRejectsExactlyThePageLocatorCollisions() throws Exception {
        var sources = Set.of(SOURCE, "lake.raw.other");
        var original = "SELECT id FROM lake.raw.source UNION ALL SELECT id FROM lake.raw.other";
        var withAlias = """
                SELECT id AS "%s" FROM lake.raw.source UNION ALL SELECT id AS "%s" FROM lake.raw.other
                """;
        String aliasSql = withAlias.formatted(PHYSICAL_ROW_POSITION_COLUMN, PHYSICAL_ROW_POSITION_COLUMN);
        var aliasedOutput = physicalUnionSql(aliasSql, false);
        var existingBaseField = physicalUnionSql(original, true);
        verifyLogicalSnapshot(aliasSql, aliasedOutput, PHYSICAL_ROW_POSITION_COLUMN);
        verifyLogicalSnapshot(original, existingBaseField, "id");
        var collision = aliasedOutput.planBytes();
        var base = existingBaseField.planBytes();
        assertThat(IndependentUnionInputs.prove(collision, sources).orElseThrow()).hasSize(2);
        assertThat(IndependentUnionInputs.prove(base, sources).orElseThrow()).hasSize(2);
        assertPhysicalLocatorCollision(collision, sources, "Physical union output already uses the row locator name");
        assertPhysicalLocatorCollision(base, sources, "Physical union source already uses the row locator name");

        // Do not restrict similar aliases or change the locator/visible schema of ordinary physical members.
        var shifted = PHYSICAL_ROW_POSITION_COLUMN + "_example";
        var similar = physicalUnionSql(withAlias.formatted(shifted, shifted), false).planBytes();
        var branches = IndependentUnionInputs.prove(similar, sources).orElseThrow();
        var physical = IndependentUnionInputs.branchPlans(similar, sources);
        assertThat(physical).hasSize(2);
        for (var branch : branches) {
            byte[] one = IndependentUnionInputs.branchPlan(similar, sources, branch.ordinal());
            assertThat(one).isEqualTo(physical.get(branch.ordinal()));
            var source = List.of(branch.sourceId().split("\\."));
            byte[] page = new PhysicalLocatorPagePlan(one, source).page(-1, 2, List.of(shifted));
            assertThat(CompiledScanSchemas.occurrences(page))
                    .extracting(CompiledScanSchemas.ReadOccurrence::sourceId).containsExactly(branch.sourceId());
        }
        assertSelectedBranchesPreserveOriginalWire(physicalUnionSql(original, false).planBytes(), sources);
    }

    private static void assertPhysicalLocatorCollision(byte[] plan, Set<String> sources, String message) {
        assertThatThrownBy(() -> IndependentUnionInputs.branchPlans(plan, sources))
                .isInstanceOf(IllegalArgumentException.class).hasMessage(message);
        // Single-member specialization must check all original reads, even when this member alone works.
        for (int selected : List.of(0, 1)) {
            assertThatThrownBy(() -> IndependentUnionInputs.branchPlan(plan, sources, selected))
                    .isInstanceOf(IllegalArgumentException.class).hasMessage(message);
        }
    }

    private static void verifyLogicalSnapshot(String sql, AuthorizedRelation relation, String field) throws Exception {
        assertThat(relation.outputNames()).containsExactly(field);
        var definition = CanonicalJsonMapper.writeValueAsString(Map.of(
                "source_snapshots", Map.of(SOURCE, "101", "lake.raw.other", "102"),
                "source_query", sql, "schema", Map.of(field, "BIGINT"),
                "lineage", List.of(SOURCE, "lake.raw.other"), "retention_until_epoch_ms", 1_893_456_000_000L,
                "read_strategy", "SNAPSHOT"));
        var validator = new TrainingDatasetDefinitionValidator();
        var output = validator.verifyCompiled(validator.validatePublic(definition, false), relation);
        assertThat(output).isNotNull();
    }

    private static AuthorizedRelation physicalUnionSql(String sql, boolean leftContainsLocator) {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.plus().add("lake", new AbstractSchema()).add("raw", new AbstractSchema());
        var columns = List.of(leftContainsLocator ? PHYSICAL_ROW_POSITION_COLUMN : "label", "label");
        var names = List.of("source", "other");
        for (int index = 0; index < names.size(); index++) {
            String name = columns.get(index);
            schema.add(names.get(index), new AbstractTable() {
                @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                    return factory.builder().add("id", SqlTypeName.BIGINT).add(name, SqlTypeName.BIGINT).build();
                }
            });
        }
        var planner = new PangrovaPlanner(root, List.of("lake", "raw"));
        var compiler = new SqlCompiler(planner, new SubstraitConverter(), new SubstraitPlanSerializer());
        var planned = planner.plan(sql).toPlannedQuery();
        byte[] bytes = planned.serializeValidated(compiler);
        return new AuthorizedRelation(bytes, planned.splitSources(), planned.columnNames(),
                planned.queryOutputColumnTypeNames(), planned.effectivePlanDigest(), planned.isSplitIndependent(),
                CompiledScanSchemas.extract(bytes), Map.of(), planned.serializeAuthorizedStageGraph(compiler, 1));
    }

    private static void assertSelectedBranchesPreserveOriginalWire(byte[] admitted, Set<String> sources) {
        final Plan original;
        try {
            original = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(admitted);
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new AssertionError(failure);
        }
        var root = original.getRelations(0).getRoot();
        var all = IndependentUnionInputs.branchPlans(admitted, sources);
        var branches = IndependentUnionInputs.prove(admitted, sources).orElseThrow();
        var distinct = new java.util.HashSet<String>();
        for (var branch : branches) {
            byte[] originalWire = original.toBuilder().setRelations(0, original.getRelations(0).toBuilder()
                    .setRoot(root.toBuilder().setInput(branch.relation()))).build().toByteArray();
            byte[] one = IndependentUnionInputs.branchPlan(admitted, sources, branch.ordinal());
            assertThat(one).isEqualTo(originalWire).isEqualTo(all.get(branch.ordinal()));
            String key = Sha256Digests.sha256Hex(originalWire);
            assertThat(Sha256Digests.sha256Hex(one)).isEqualTo(key);
            assertThat(distinct.add(key)).isTrue();
            var name = List.of(branch.sourceId().split("\\."));
            for (long confirmed : List.of(-1L, 1L)) {
                var page = new PhysicalLocatorPagePlan(one, name).page(confirmed, 2, List.of("id"));
                var legacy = new PhysicalLocatorPagePlan(originalWire, name).page(confirmed, 2, List.of("id"));
                assertThat(page).isEqualTo(legacy);
                assertThat(CompiledScanSchemas.occurrences(page))
                        .extracting(CompiledScanSchemas.ReadOccurrence::sourceId).containsExactly(branch.sourceId());
            }
        }
        assertThat(branches.stream().map(IndependentUnionInputs.Branch::sourceId).collect(Collectors.toSet()))
                .isEqualTo(sources);
    }

    private static byte[] physicalUnion(List<String> sources, boolean firstNullable) {
        var union = SetRel.newBuilder().setOp(SetRel.SetOp.SET_OP_UNION_ALL);
        for (var source : sources) {
            var nullability = firstNullable && union.getInputsCount() == 0
                    ? Type.Nullability.NULLABILITY_NULLABLE : Type.Nullability.NULLABILITY_REQUIRED;
            var field = Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(nullability));
            var schema = NamedStruct.newBuilder().addNames("id").setStruct(Type.Struct.newBuilder().addTypes(field));
            var read = ReadRel.newBuilder().setBaseSchema(schema).setNamedTable(ReadRel.NamedTable.newBuilder()
                    .addAllNames(List.of(source.split("\\."))));
            union.addInputs(Rel.newBuilder().setRead(read));
        }
        return Plan.newBuilder().setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().addNames("id")
                        .setInput(Rel.newBuilder().setSet(union)))).build().toByteArray();
    }

    private static void requireOriginalAllocation(AuthorizedStageGraph graph, Set<String> sources) {
        var splits = new java.util.HashMap<String, List<GenerationSplit>>();
        sources.forEach(source -> splits.put(source, List.of(partition(source, source + "-object", 100))));
        if (graph.stages().stream().anyMatch(stage -> stage.sources().size() > 1 && stage.parallelism() != 1
                && IndependentUnionInputs.prove(stage.serializedPlan().planBytes(), stage.sources().stream()
                        .map(SplitSourceDescriptor::qualifiedName).collect(java.util.stream.Collectors.toSet()))
                        .isEmpty())) {
            assertThatThrownBy(() -> FeatureExportStageGraph.fixedAllocation(graph, splits))
                    .hasMessageContaining("one proven partition");
            return;
        }
        var allocation = FeatureExportStageGraph.fixedAllocation(graph, splits);
        for (var stage : graph.stages()) {
            assertThat(allocation.pages(stage.stageId()).stream().flatMap(List::stream))
                    .containsExactlyInAnyOrderElementsOf(stage.sources().stream()
                            .flatMap(source -> splits.get(source.qualifiedName()).stream()).toList());
        }
    }

    @Test
    void sourceVectorDependencyCommitmentIsExactAndCanonical() {
        String schema = "a".repeat(64);
        String right = "lake.raw.other";
        var sources = Map.of(SOURCE, "42", right, "17");
        var first = GenerationDependencySet.sourceSnapshotsWithOutputSchema(sources, schema);
        assertThat(first.hasOutputSchema(Map.of(right, "17", SOURCE, "42"), schema)).isTrue();
        assertThat(first.dependencies()).hasSize(3);
        assertThat(first.sha256()).isNotEqualTo(
                GenerationDependencySet.sourceSnapshotsWithOutputSchema(Map.of(SOURCE, "42", right, "18"), schema)
                        .sha256());
        assertThat(GenerationDependencySet.sourceSnapshotsWithOutputSchema(Map.of(SOURCE, "42"), schema))
                .isEqualTo(GenerationDependencySet.sourceSnapshotWithOutputSchema(SOURCE, "42", schema));
    }

    private static AuthorizedStageGraph vectorGraph(String rightSource) {
        var schema = schema();
        var producer = Rel.newBuilder().setExchange(ExchangeRel.newBuilder().setInput(read(SOURCE, schema))
                .setPartitionCount(1).setRoundRobin(ExchangeRel.RoundRobin.newBuilder().setExact(true))).build();
        var detail = ExchangeInputDetail.newBuilder().setPlanNodeId("gather-input").setExchangeId("gather")
                .setUpstreamStageId(1).setDownstreamStageId(0).setPartitionCount(1)
                .setDistribution(ExchangeDistribution.EXCHANGE_DISTRIBUTION_SINGLETON)
                .setBatchSerde(BatchSerde.BATCH_SERDE_ARROW_BATCH).setRequireComplete(true).setOutputSchema(schema)
                .build();
        var input = Rel.newBuilder().setExtensionLeaf(ExtensionLeafRel.newBuilder().setDetail(Any.pack(
                RelationDetailEnvelope.newBuilder().setSchemaVersion(1).setExchangeInput(detail).build()))).build();
        var terminal = Rel.newBuilder().setSet(SetRel.newBuilder().setOp(SetRel.SetOp.SET_OP_UNION_ALL)
                .addInputs(input).addInputs(read(rightSource, schema))).build();
        return new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT, List.of(
                stage(0, 1, "OUTPUT", terminal, rightSource), stage(1, 2, "COMPUTE", producer, SOURCE)),
                List.of(new StageTransfer(1, 0, ShuffleType.SINGLETON, List.of(), "gather",
                        1, BatchSerde.BATCH_SERDE_ARROW_BATCH, true)));
    }

    private static AuthorizedStageGraph.SerializedStage stage(int id, int parallelism, String type,
            Rel relation, String source) {
        var plan = Plan.newBuilder().addRelations(PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().setInput(relation).addNames("label"))).build();
        var parts = source.split("\\.");
        var descriptor = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName(parts[0], parts[1], parts[2])), Constraint.EMPTY, List.of("label"), Optional.empty());
        return new AuthorizedStageGraph.SerializedStage(id, parallelism, type,
                new SerializedPlanFragment(plan.toByteArray(), List.of(), List.of()), List.of(descriptor),
                List.of("label"), List.of(), List.of(), 0, 0);
    }

    private static NamedStruct schema() {
        return NamedStruct.newBuilder().addNames("label")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
    }

    private static Rel read(String source, NamedStruct schema) {
        return Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of(source.split("\\."))))).build();
    }

    private static AuthorizedStageGraph graph(int parallelism) {
        var schema = NamedStruct.newBuilder().addNames("label")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(
                                Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addNames("lake").addNames("raw").addNames("source")))
                .build();
        var plan = Plan.newBuilder().addRelations(PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().setInput(read).addNames("label"))).build();
        var source = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "raw", "source")), Constraint.EMPTY, List.of("label"), Optional.empty());
        return new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT,
                List.of(new AuthorizedStageGraph.SerializedStage(0, parallelism, "OUTPUT",
                        new SerializedPlanFragment(plan.toByteArray(), List.of(), List.of()), List.of(source),
                        List.of("label"), List.of(), List.of(), 0, 0)), List.of());
    }

    private static GenerationSplit partition(String id, long rows) {
        return partition(SOURCE, id, rows);
    }

    private static GenerationSplit partition(String source, String id, long rows) {
        return GenerationSplit.of(id, DataSplit.newBuilder().setDataObjectId(id).setSourceId(source)
                .setFileDetail(FileSplitDetail.newBuilder().setScanPartition(
                        ScanPartitionDetail.newBuilder().setPhysicalRows(rows)))
                .build().toByteArray());
    }
}
