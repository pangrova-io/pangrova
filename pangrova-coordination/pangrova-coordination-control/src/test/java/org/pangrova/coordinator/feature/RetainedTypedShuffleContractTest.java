package org.pangrova.coordinator.feature;

import com.google.protobuf.Any;
import io.substrait.proto.ComparisonJoinKey;
import io.substrait.proto.ExchangeRel;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.HashJoinRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.StageTransfer;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.enums.ShuffleType;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.BatchSerde;
import org.pangrova.protocol.v2.ExchangeDistribution;
import org.pangrova.protocol.v2.ExchangeInputDetail;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedTypedShuffleContractTest {
    private record Input(SplitSourceDescriptor source, NamedStruct schema, LogicalType vector, Rel read) {}

    @Test
    void exactTwoOriginalSourcesCarryDifferentVectorFieldOrdinalsThroughHashShuffle() {
        var relation = relation(false, false, false);
        var result = RetainedTypedShuffleContract.require(relation);
        assertThat(result).extracting(ResultColumnLogicalType::getColumnIndex).containsExactly(1, 3);
        assertThat(result).extracting(column -> column.getLogicalType().getCanonicalSql())
                .containsExactly("VECTOR(3)", "VECTOR(7,DOUBLE)");
        var schema = DurableTabularExportPlanner.trainingOutputSchema(relation);
        assertThat(DurableTabularExportPlanner.typedOutputColumns(relation, schema, false, true)).isEqualTo(result);
        assertThatThrownBy(() -> DurableTabularExportPlanner.typedOutputColumns(relation, schema, true))
                .hasMessageContaining("qualified original singleton");
    }

    @Test
    void originalPublicDefinitionAndPublishedDependencyReadbackKeepExactLogicalRoster() {
        var relation = relation(false, false, false);
        var validator = new TrainingDatasetDefinitionValidator(false);
        String raw = """
                {"source_snapshots":{"lake.db.ice":"7","lake.db.lance":"7"},
                "source_query":"SELECT id_a,va,id_b,vb FROM lake.db.ice JOIN lake.db.lance ON id_a=id_b",
                "schema":{"id_a":"BIGINT","va":"VECTOR(3)","id_b":"BIGINT","vb":"VECTOR(7,DOUBLE)"},
                "lineage":["lake.db.ice","lake.db.lance"],"retention_until_epoch_ms":1893456000000,
                "read_strategy":"MATERIALIZED"}
                """;
        assertThatThrownBy(() -> validator.validatePublic(raw, true, true, true))
                .hasMessageContaining("singleton SNAPSHOT");
        assertThatThrownBy(() -> validator.validatePublic(raw, false, true, true, true))
                .hasMessageContaining("Multi-source materialized Dataset is not qualified");
        var logical = validator.validatePublic(raw, true, false, false, true);
        var compiled = validator.verifyCompiled(logical, relation);
        var physical = DurableTabularExportPlanner.trainingOutputSchema(relation);
        var types = RetainedTypedShuffleContract.require(relation);
        var owner = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition(
                new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key(
                        new org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId(
                                "tenant", "lake", "db", "dataset"), 1),
                new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source(
                        "lake.db.ice", "7", "ICEBERG", "uuid", "s3://bucket/ice", "a".repeat(64)),
                relation.outputNames(), compiled.base64(), compiled.sha256(), logical.retentionUntil(), "pin",
                logical.strategy(), "b".repeat(64), false, true);
        var snapshots = logical.sourceSnapshots();
        var digest = java.util.HexFormat.of().formatHex(org.pangrova.protocol.type.TabularVectorSchemaContract
                .commitment(physical, types).toByteArray());
        var dependencies = org.pangrova.generation.api.dependency.GenerationDependencySet
                .sourceSnapshotsWithTypedOutputSchema(snapshots, compiled.sha256(), digest);
        assertThat(org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.require(
                owner, logical.schemaJson(), snapshots, dependencies)).isEqualTo(types);
        assertThatThrownBy(() -> org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.require(
                owner, logical.schemaJson().replace("VECTOR(3)", "VECTOR(4)"), snapshots, dependencies))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.require(
                owner, logical.schemaJson(), Map.of("lake.db.ice", "7", "lake.db.lance", "8"), dependencies))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void freezesOriginalComputeAndTypedTerminalWithoutChangingStageSourcesOrHashEdges() throws Exception {
        var relation = relation(false, false, false);
        var physical = DurableTabularExportPlanner.trainingOutputSchema(relation);
        var types = RetainedTypedShuffleContract.require(relation);
        var export = org.pangrova.planner.generation.TabularExportPlanBuilder.build(relation.planBytes(), types);
        var sink = org.pangrova.protocol.v2.OperatorBinding.newBuilder().setPlanNodeId(export.planNodeId())
                .setCapability(export.capability()).setOutputArtifact(org.pangrova.protocol.v2.ArtifactWriteBinding
                        .newBuilder().setTabularOutputSchema(physical).addAllTabularOutputLogicalTypes(types)
                        .setTabularOutputCohort(org.pangrova.protocol.v2.TabularOutputCohort
                                .TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1)).build();
        var sources = relation.sources().stream().collect(java.util.stream.Collectors.toMap(
                SplitSourceDescriptor::qualifiedName, source -> List.of(
                        org.pangrova.generation.api.page.GenerationSplit.of(source.qualifiedName(),
                                org.pangrova.protocol.v2.DataSplit.newBuilder()
                                        .setSourceId(source.qualifiedName()).setDataObjectId(source.qualifiedName())
                                        .setLength(32).build().toByteArray()))));
        var prepared = FeatureExportStageGraph.prepare(relation.stageGraph(), "typed-shuffle-test", sources,
                sink, 2, Optional.empty(), Optional.empty(), 1024);
        assertThat(prepared.graph().requireStage(1).exactSourceReadBytesPerTask()).isEqualTo(1024);
        assertThat(prepared.graph().requireStage(2).exactSourceReadBytesPerTask()).isEqualTo(1024);
        assertThat(prepared.graph().requireStage(0).publicationOutput()).isTrue();
        assertThat(org.pangrova.protocol.v2.OperatorBindingSet.parseFrom(
                prepared.graph().requireStage(0).bindingSetBytes()).getBindingsList()).containsExactly(sink);
        for (int stage : List.of(1, 2)) {
            assertThat(org.pangrova.protocol.v2.OperatorBindingSet.parseFrom(
                    prepared.graph().requireStage(stage).bindingSetBytes()).getBindingsList()).isEmpty();
        }
        assertThat(prepared.pages()).hasSize(6);
    }

    @Test
    void missingIntermediateTypeAndSamePhysicalListWrongDimensionAreRejected() {
        for (var relation : List.of(relation(true, false, false), relation(false, true, false),
                relation(false, false, true))) {
            assertThatThrownBy(() -> RetainedTypedShuffleContract.require(relation))
                    .hasMessageContaining("exact original VECTOR field ordinals");
        }
    }

    @Test
    void exactSourceDeclarationCannotBeSubstitutedBySamePhysicalList() {
        var relation = relation(false, false, false);
        var substitute = input("ice", "id_a", "va", 4, VectorElementType.FLOAT);
        assertThat(substitute.schema().toByteArray()).isEqualTo(relation.requireSourceSchema("lake.db.ice"));
        var changed = new AuthorizedRelation(relation.planBytes(), List.of(substitute.source(), relation.sources().get(1)),
                relation.outputNames(), relation.outputTypeNames(), relation.effectivePlanDigest(), false,
                relation.sourceSchemas(), relation.observedPolicies(), relation.stageGraph());
        assertThatThrownBy(() -> RetainedTypedShuffleContract.require(changed))
                .hasMessageContaining("exact original VECTOR field ordinals");
    }

    @Test
    void signedTypedPairCannotBorrowSingletonOrOrdinaryInventory() {
        var formats = Set.of(Set.of(ConnectorFormat.ICEBERG, ConnectorFormat.LANCE));
        var cohort = List.of(new TrainingDatasetStatementService.SourceVersion("lake.db.ice", "ICEBERG", "7"),
                new TrainingDatasetStatementService.SourceVersion("lake.db.lance", "LANCE", "8"));
        String artifact = "a".repeat(64);
        String inventory = "b".repeat(64);
        var ordinary = DatasetPhysicalServingPolicy.unavailable()
                .withQualifiedComputeExport(artifact, proof(artifact, "1", inventory, formats))
                .withQualifiedTerminalExport(artifact, proof(artifact, "2", inventory, formats))
                .withQualifiedPublicMaterialized(artifact, proof(artifact, "3", inventory, formats));
        assertThat(ordinary.typedMaterializedInventory(cohort)).isEmpty();
        var singleton = ordinary.withQualifiedTypedMaterialized(artifact,
                proof(artifact, "4", inventory, Set.of(Set.of(ConnectorFormat.ICEBERG))));
        assertThat(singleton.typedMaterializedInventory(cohort)).isEmpty();
        var qualified = ordinary.withQualifiedTypedMaterialized(artifact, proof(artifact, "4", inventory, formats));
        assertThat(qualified.typedMaterializedInventory(cohort)).contains(inventory);
        assertThat(qualified.typedMaterializedInventory(List.of(cohort.get(0), cohort.get(0)))).isEmpty();
        assertThat(qualified.typedMaterializedInventory(List.of(cohort.get(0)))).isEmpty();
        assertThat(ordinary.withQualifiedTypedMaterialized(artifact, proof(artifact, "4", "c".repeat(64), formats))
                .typedMaterializedInventory(cohort)).isEmpty();
    }

    private static DatasetPhysicalServingPolicy.Qualification proof(String artifact, String acceptance,
            String inventory, Set<Set<ConnectorFormat>> formats) {
        return new DatasetPhysicalServingPolicy.Qualification(artifact, acceptance.repeat(64), inventory, formats);
    }

    private static AuthorizedRelation relation(boolean missing, boolean wrong, boolean wrongOutput) {
        var left = input("ice", "id_a", "va", 3, VectorElementType.FLOAT);
        var right = input("lance", "id_b", "vb", 7, VectorElementType.DOUBLE);
        var edges = List.of(edge(1, "left"), edge(2, "right"));
        var otherDimension = VectorLogicalType.create(4, VectorLogicalType.FLOAT32,
                left.vector().getSubstraitType().getList().getNullability()
                        == io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE,
                left.vector().getSubstraitType().getList().getType().getFp32().getNullability()
                        == io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE);
        var leftTypes = missing ? List.<ResultColumnLogicalType>of() : List.of(column(1,
                wrong ? otherDimension : left.vector()));
        var a = stage(1, "COMPUTE", producer(left), List.of(left.source()), left.schema().getNamesList(), leftTypes);
        var b = stage(2, "COMPUTE", producer(right), List.of(right.source()), right.schema().getNamesList(),
                List.of(column(1, right.vector())));
        var joined = join(exchange(edges.get(0), left.schema()), exchange(edges.get(1), right.schema()));
        var names = new ArrayList<>(left.schema().getNamesList());
        names.addAll(right.schema().getNamesList());
        var output = stage(0, "OUTPUT", joined, List.of(), names,
                List.of(column(1, wrongOutput ? otherDimension : left.vector()), column(3, right.vector())));
        var graph = new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT, List.of(output, a, b), edges);
        var full = plan(join(left.read(), right.read()), names);
        return new AuthorizedRelation(full.toByteArray(), List.of(left.source(), right.source()),
                List.of("id_a", "va", "id_b", "vb"), List.of("BIGINT", "VECTOR(3)", "BIGINT", "VECTOR(7,DOUBLE)"),
                "fixture", false, Map.of(left.source().qualifiedName(), left.schema().toByteArray(),
                        right.source().qualifiedName(), right.schema().toByteArray()), Map.of(), graph);
    }

    private static Input input(String table, String id, String vectorName, int dimension, VectorElementType element) {
        var name = new QualifiedTableName("lake", "db", table);
        var columns = List.of(new ConnectorTableMetadata.Column(id, PangrovaType.BIGINT),
                new ConnectorTableMetadata.Column(vectorName, PangrovaType.VECTOR, OptionalInt.empty(),
                        new VectorType(dimension, element)));
        var names = columns.stream().map(ConnectorTableMetadata.Column::name).toList();
        var metadata = new ConnectorTableMetadata(new SchemaTableName("db", table), names, columns, Map.of());
        var chosen = new ConnectorReadSelection(new ConnectorTableHandle() {},
                new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT), TableStatistics.UNKNOWN,
                ReadSnapshotState.SNAPSHOT, OptionalLong.of(7), "selected-" + table,
                Optional.empty(), Optional.empty(), Optional.empty());
        var scan = new SplitSourceDescriptor(PlanningRelationAuthority.physical(name), Constraint.EMPTY, names,
                Optional.of(chosen));
        var compiled = NativeDatasetSchemaCompiler.compile(columns);
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(compiled.schema())
                .setNamedTable(ReadRel.NamedTable.newBuilder().addNames("lake").addNames("db").addNames(table))).build();
        return new Input(scan, compiled.schema(), compiled.columnTypes().get(1), read);
    }

    private static StageTransfer edge(int producer, String id) {
        return new StageTransfer(producer, 0, ShuffleType.HASH, List.of(0), id, 2,
                BatchSerde.BATCH_SERDE_ARROW_BATCH, true);
    }

    private static Rel producer(Input input) {
        return Rel.newBuilder().setExchange(ExchangeRel.newBuilder().setInput(input.read()).setPartitionCount(2)
                .setScatterByFields(ExchangeRel.ScatterFields.newBuilder().addFields(
                        SubstraitRelationLayout.rootFieldReference(0).getSelection()))).build();
    }

    private static Rel exchange(StageTransfer edge, NamedStruct schema) {
        var input = ExchangeInputDetail.newBuilder().setPlanNodeId("input-" + edge.exchangeId())
                .setExchangeId(edge.exchangeId()).setUpstreamStageId(edge.upstreamStageId())
                .setDownstreamStageId(edge.downstreamStageId()).setPartitionCount(edge.partitionCount())
                .setDistribution(ExchangeDistribution.EXCHANGE_DISTRIBUTION_HASH).setRequireComplete(true)
                .setBatchSerde(edge.batchSerde()).setOutputSchema(schema).build();
        return Rel.newBuilder().setExtensionLeaf(ExtensionLeafRel.newBuilder().setDetail(Any.pack(
                RelationDetailEnvelope.newBuilder().setSchemaVersion(1).setExchangeInput(input).build()))).build();
    }

    private static Rel join(Rel left, Rel right) {
        var key = SubstraitRelationLayout.rootFieldReference(0).getSelection();
        return Rel.newBuilder().setHashJoin(HashJoinRel.newBuilder().setLeft(left).setRight(right)
                .setType(HashJoinRel.JoinType.JOIN_TYPE_INNER).addKeys(ComparisonJoinKey.newBuilder()
                        .setLeft(key).setRight(key).setComparison(ComparisonJoinKey.ComparisonType.newBuilder()
                                .setSimple(ComparisonJoinKey.SimpleComparisonType.SIMPLE_COMPARISON_TYPE_EQ)))).build();
    }

    private static ResultColumnLogicalType column(int ordinal, LogicalType type) {
        return ResultColumnLogicalType.newBuilder().setColumnIndex(ordinal).setLogicalType(type).build();
    }

    private static AuthorizedStageGraph.SerializedStage stage(int id, String role, Rel rel,
            List<SplitSourceDescriptor> sources, List<String> names, List<ResultColumnLogicalType> types) {
        var p = plan(rel, names);
        return new AuthorizedStageGraph.SerializedStage(id, 2, role,
                new SerializedPlanFragment(p.toByteArray(), List.of(), List.of()), sources,
                SubstraitRelationLayout.topLevelNames(SubstraitRelationLayout.rootSchema(p.getRelations(0).getRoot())),
                List.of(), types, 0, 0);
    }

    private static Plan plan(Rel rel, List<String> names) {
        return Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(
                RelRoot.newBuilder().setInput(rel).addAllNames(names))).build();
    }
}
