package org.pangrova.coordinator.feature;

import io.substrait.proto.Expression;
import io.substrait.proto.FetchRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SortField;
import io.substrait.proto.SortRel;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.ResolvedRetrievalGeneration;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.execution.stage.intent.RetrievalGenerationIntent;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.api.enums.RetrievalKind;
import org.pangrova.planner.api.enums.RetrievalScoreDirection;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.api.retrieval.RetrievalTopKPlanHint;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.ModelAvailability;
import org.pangrova.protocol.v2.NamedValue;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TypedValue;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Non-exact retrieval export binds only an exact frozen published generation, never a guess. */
class FeatureExportRetrievalBindingTest {
    private static final String TENANT = "tenant-a";
    private static final String SOURCE = "catalog.sales.documents";
    private static final String SNAPSHOT = "41";
    private static final String SOURCE_KEY = "VECTOR:embedding";
    private static final UserIdentity USER = new UserIdentity("ai-user", Set.of(), Map.of(), Instant.EPOCH);
    private static final Instant DEADLINE = Instant.EPOCH.plusSeconds(60);
    private static final FeatureExportBindingResolver.Scope SCOPE =
            new FeatureExportBindingResolver.Scope(TENANT, USER, DEADLINE);
    private static final String PREFIX = "feature-view/catalog/sales/view/v1";

    @Test
    void frozenRetrievalIntentBindsExactPublishedGenerationIntoTheFrozenPlan() {
        var fixture = fixture();
        var resolved = resolved(fixture.intent(), fixture.binding());
        var resolver = resolver(intent -> {
            assertThat(intent).isEqualTo(fixture.intent());
            return Optional.of(resolved);
        });

        var bindings = resolver.resolve(fixture.graph(), SCOPE, PREFIX, List.of(fixture.intent()));

        assertThat(bindings.models()).isEmpty();
        assertThat(bindings.stages()).containsOnlyKeys(0);
        var stage = bindings.stages().get(0);
        assertThat(stage.operatorBindings()).singleElement().satisfies(operator -> {
            assertThat(operator.getPlanNodeId()).isEqualTo(PREFIX + "-stage-0-topk-0");
            assertThat(operator.getCapability()).isEqualTo(BuiltInCapabilityCatalog.hnswRetrievalPlanRef());
            assertThat(operator.getArtifactsList()).singleElement().satisfies(artifact -> {
                assertThat(artifact.getArtifactId()).isEqualTo("index-1");
                assertThat(artifact.getArtifactType()).isEqualTo("VECTOR_INDEX");
                assertThat(artifact.getGeneration()).isEqualTo("7");
                assertThat(artifact.getSourceId()).isEqualTo(SOURCE);
                assertThat(artifact.getSourceSnapshot()).isEqualTo(SNAPSHOT);
                assertThat(artifact.getSplitObjectsCount()).isZero();
            });
        });
        FeatureExportStageGraph.requireAdmitted(fixture.graph(), Set.of(SOURCE), false,
                bindings.stages(), bindings.models());
    }

    @Test
    void missingOrForeignFrozenIntentStaysFailClosed() {
        var fixture = fixture();
        var resolver = resolver(intent -> Optional.of(resolved(fixture.intent(), fixture.binding())));

        assertThatThrownBy(() -> resolver.resolve(fixture.graph(), SCOPE, PREFIX))
                .hasMessageContaining("exact published generation intent");
        var foreign = new RetrievalGenerationIntent(TENANT, "FULL_TEXT:body", "index-2", "TEXT_INDEX", "7",
                SOURCE, SNAPSHOT, fixture.intent().sourceProof(),
                BuiltInCapabilityCatalog.bm25RetrievalPlanRef(), List.of(), 10);
        assertThatThrownBy(() -> resolver.resolve(fixture.graph(), SCOPE, PREFIX, List.of(foreign)))
                .hasMessageContaining("exact published generation intent");
        assertThatThrownBy(() -> resolver.resolve(fixture.graph(), SCOPE, PREFIX,
                List.of(fixture.intent(), foreign)))
                .hasMessageContaining("foreign to this export graph");
    }

    @Test
    void mismatchedTenantSourceSnapshotProofAndCapabilityIdentityAreRejected() {
        var fixture = fixture();
        var resolver = resolver(intent -> Optional.of(resolved(fixture.intent(), fixture.binding())));

        var foreignTenant = new RetrievalGenerationIntent("tenant-b", SOURCE_KEY, "index-1", "VECTOR_INDEX", "7",
                SOURCE, SNAPSHOT, fixture.intent().sourceProof(),
                BuiltInCapabilityCatalog.hnswRetrievalPlanRef(),
                fixture.intent().invocationOptions(), 10);
        assertThatThrownBy(() -> resolver.resolve(fixture.graph(), SCOPE, PREFIX, List.of(foreignTenant)))
                .hasMessageContaining("exact tenant");

        var staleSnapshot = new RetrievalGenerationIntent(TENANT, SOURCE_KEY, "index-1", "VECTOR_INDEX", "7",
                SOURCE, "42", fixture.intent().sourceProof(),
                BuiltInCapabilityCatalog.hnswRetrievalPlanRef(),
                fixture.intent().invocationOptions(), 10);
        assertThatThrownBy(() -> resolver.resolve(fixture.graph(), SCOPE, PREFIX, List.of(staleSnapshot)))
                .hasMessageContaining("selected snapshot");

        var foreignProof = new RetrievalGenerationIntent(TENANT, SOURCE_KEY, "index-1", "VECTOR_INDEX", "7",
                SOURCE, SNAPSHOT, new NativeSourceIdentity("other-source", "a".repeat(64)),
                BuiltInCapabilityCatalog.hnswRetrievalPlanRef(),
                fixture.intent().invocationOptions(), 10);
        assertThatThrownBy(() -> resolver.resolve(fixture.graph(), SCOPE, PREFIX, List.of(foreignProof)))
                .hasMessageContaining("source proof");

        CapabilityRef alteredVersion = BuiltInCapabilityCatalog.hnswRetrievalPlanRef().toBuilder()
                .setSemanticVersion("9.9.9").build();
        var wrongCapability = new RetrievalGenerationIntent(TENANT, SOURCE_KEY, "index-1", "VECTOR_INDEX", "7",
                SOURCE, SNAPSHOT, fixture.intent().sourceProof(), alteredVersion,
                fixture.intent().invocationOptions(), 10);
        assertThatThrownBy(() -> resolver.resolve(fixture.graph(), SCOPE, PREFIX, List.of(wrongCapability)))
                .hasMessageContaining("capability version/signature");

        var wrongType = new RetrievalGenerationIntent(TENANT, SOURCE_KEY, "index-1", "TEXT_INDEX", "7",
                SOURCE, SNAPSHOT, fixture.intent().sourceProof(),
                BuiltInCapabilityCatalog.hnswRetrievalPlanRef(),
                fixture.intent().invocationOptions(), 10);
        assertThatThrownBy(() -> resolver.resolve(fixture.graph(), SCOPE, PREFIX, List.of(wrongType)))
                .hasMessageContaining("artifact type");
    }

    @Test
    void unavailableOrStalePublishedGenerationAndMismatchedBindingAreRejected() {
        var fixture = fixture();
        var missingPublication = resolver(intent -> Optional.empty());
        assertThatThrownBy(() -> missingPublication.resolve(fixture.graph(), SCOPE, PREFIX,
                List.of(fixture.intent())))
                .hasMessageContaining("missing, stale or foreign");

        var staleBinding = ArtifactBinding.newBuilder().setArtifactId("index-2").setArtifactType("VECTOR_INDEX")
                .setGeneration("7").setSourceId(SOURCE).setSourceSnapshot(SNAPSHOT)
                .setReadEpoch("c".repeat(64)).build();
        var mismatchedBinding = resolver(intent -> Optional.of(resolved(fixture.intent(), staleBinding)));
        assertThatThrownBy(() -> mismatchedBinding.resolve(fixture.graph(), SCOPE, PREFIX,
                List.of(fixture.intent())))
                .hasMessageContaining("Resolved retrieval binding differs from its frozen published identity");

        var noPublisher = new FeatureExportBindingResolver(selector(), identity(), null);
        assertThatThrownBy(() -> noPublisher.resolve(fixture.graph(), SCOPE, PREFIX, List.of(fixture.intent())))
                .hasMessageContaining("exact published generation owner");
    }

    private record Fixture(AuthorizedStageGraph graph, RetrievalGenerationIntent intent, ArtifactBinding binding) {}

    private static Fixture fixture() {
        var connector = new GeneratedBuildTestConnectors.SnapshotConnector(Map.of(), SNAPSHOT, () -> {});
        var metadata = connector.getMetadata(null);
        var handle = metadata.getTableHandle(null, new SchemaTableName("sales", "documents"));
        var selected = metadata.bindRead(null, handle);
        var descriptor = new SplitSourceDescriptor(
                PlanningRelationAuthority.physical(new QualifiedTableName("catalog", "sales", "documents")),
                Constraint.EMPTY, List.of("embedding"), Optional.of(selected));
        var schema = schema("id", "score");
        var hint = new RetrievalTopKPlanHint(RetrievalKind.VECTOR, SOURCE_KEY, 1, 10,
                RetrievalScoreDirection.LOWER_IS_BETTER, List.of(0), schema.toByteArray());
        var stage = new AuthorizedStageGraph.SerializedStage(0, 1, "OUTPUT",
                new SerializedPlanFragment(retrievalPlan(schema), List.of(hint), List.of()),
                List.of(descriptor), List.of("id", "score"), List.of(), List.of(), 0, 0);
        var graph = new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT, List.of(stage), List.of());
        var proof = new NativeSourceIdentity(selected.sourceIdentity(),
                selected.physicalOwner().orElseThrow().identity());
        var option = NamedValue.newBuilder().setName("ef_search")
                .setValue(TypedValue.newBuilder()
                        .setType(LogicalType.newBuilder().setCanonicalSql("BIGINT"))
                        .setInt64Value(10)).build();
        var intent = new RetrievalGenerationIntent(TENANT, SOURCE_KEY, "index-1", "VECTOR_INDEX", "7",
                SOURCE, SNAPSHOT, proof, BuiltInCapabilityCatalog.hnswRetrievalPlanRef(),
                List.of(option), 10);
        var binding = ArtifactBinding.newBuilder().setArtifactId("index-1").setArtifactType("VECTOR_INDEX")
                .setGeneration("7").setSourceId(SOURCE).setSourceSnapshot(SNAPSHOT)
                .setReadEpoch("c".repeat(64)).build();
        return new Fixture(graph, intent, binding);
    }

    private static ResolvedRetrievalGeneration resolved(RetrievalGenerationIntent intent, ArtifactBinding binding) {
        return new ResolvedRetrievalGeneration(intent, binding, 1, 10);
    }

    private static FeatureExportBindingResolver resolver(
            FeatureExportRetrievalGenerations retrievals) {
        return new FeatureExportBindingResolver(selector(), identity(), retrievals);
    }

    private static FeatureExportModelIdentity identity() {
        return (tenant, user, kind, name, deadline) -> {
            throw new AssertionError("A retrieval-only export must not consult the model registry");
        };
    }

    private static NamedStruct schema(String... names) {
        var builder = NamedStruct.newBuilder().setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED));
        for (int i = 0; i < names.length; i++) {
            builder.addNames(names[i]);
            builder.getStructBuilder().addTypes(i == 0
                    ? Type.newBuilder().setI64(Type.I64.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_NULLABLE))
                    : Type.newBuilder().setFp64(Type.FP64.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_NULLABLE)));
        }
        return builder.build();
    }

    private static byte[] retrievalPlan(NamedStruct schema) {
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder()
                        .addAllNames(List.of("catalog", "sales", "documents")))).build();
        var sort = Rel.newBuilder().setSort(SortRel.newBuilder().setInput(read).addSorts(
                SortField.newBuilder()
                        .setExpr(org.pangrova.protocol.substrait.SubstraitRelationLayout.rootFieldReference(1))
                        .setDirection(SortField.SortDirection.SORT_DIRECTION_ASC_NULLS_LAST))).build();
        var fetch = Rel.newBuilder().setFetch(FetchRel.newBuilder().setInput(sort)
                        .setOffsetExpr(integer(0)).setCountExpr(integer(10))).build();
        return Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(
                RelRoot.newBuilder().setInput(fetch).addNames("id").addNames("score"))).build().toByteArray();
    }

    private static Expression integer(long value) {
        return Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(value)).build();
    }

    private static WorkerSelector selector() {
        return new WorkerSelector() {
            @Override public org.pangrova.coordinator.worker.WorkerInfo select(String tenantId) {
                throw new UnsupportedOperationException();
            }

            @Override public StageResourceGrant computeResourceLimit(int parallelism, int concurrentStages,
                    org.pangrova.coordinator.worker.WorkerInfo selectedWorker) {
                throw new UnsupportedOperationException();
            }

            @Override public ModelAvailability resolveExactModel(String modelName, CapabilityRef capability,
                    UserIdentity user) {
                throw new UnsupportedOperationException();
            }
        };
    }
}
