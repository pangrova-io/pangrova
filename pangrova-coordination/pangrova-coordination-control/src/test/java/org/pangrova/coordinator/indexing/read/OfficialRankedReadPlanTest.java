package org.pangrova.coordinator.indexing.read;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import io.substrait.proto.Expression;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.coordinator.query.execution.PlanFragmentFixture;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.LanceBm25TokenizerProfile;
import org.pangrova.protocol.v2.LanceOfficialBm25MatchQuery;
import org.pangrova.protocol.v2.LanceOfficialIndexQuery;
import org.pangrova.protocol.v2.LanceOfficialIndexReadIntent;
import org.pangrova.protocol.v2.LanceOfficialIndexRowDomain;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
import org.pangrova.protocol.v2.LanceIvfFlatL2Spec;
import org.pangrova.protocol.v2.LanceOfficialVectorL2Query;
import org.pangrova.protocol.v2.LanceUtf8Bm25Spec;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OfficialRankedReadPlanTest {
    @Test
    void exactPlainProjectionGetsOnlyItsChosenFieldsAndRequiredScore() {
        var ranked = OfficialRankedReadPlan.bindDirect(projected(List.of(1, 2), false), intent());
        assertThat(NativeOfficialIndexReadCodec.inspect(ranked)).isEqualTo(intent());
        var read = ranked.getRelations(0).getRoot().getInput().getRead();
        assertThat(SubstraitRelationLayout.topLevelNames(read.getBaseSchema()))
                .containsExactly("id", "body", "_score");
        assertThat(read.getBaseSchema().getStruct().getTypes(2).getFp32().getNullability())
                .isEqualTo(Type.Nullability.NULLABILITY_REQUIRED);
    }

    @Test
    void exactVectorProjectionUsesTheDistanceColumn() {
        var vector = Type.newBuilder().setList(Type.List.newBuilder().setType(
                Type.newBuilder().setFp32(Type.FP32.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE));
        var semantic = intent().toBuilder().setSpec(intent().getSpec().toBuilder()
                        .setVector(LanceIvfFlatL2Spec.newBuilder().setDimensions(2)))
                .setQuery(LanceOfficialIndexQuery.newBuilder().setVector(LanceOfficialVectorL2Query.newBuilder()
                        .addAllValues(List.of(1.0f, 0.0f)).setK(2))).build();
        var ranked = OfficialRankedReadPlan.bindDirect(projected(List.of(1, 2), false, vector), semantic);
        assertThat(NativeOfficialIndexReadCodec.inspect(ranked)).isEqualTo(semantic);
        assertThat(ranked.getRelations(0).getRoot().getNamesList()).containsExactly("id", "body", "_distance");
    }

    @Test
    void filteredOrDifferentPhysicalProjectionDoesNotBecomeARankedRead() {
        assertThatThrownBy(() -> OfficialRankedReadPlan.bindDirect(projected(List.of(1, 2), true), intent()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OfficialRankedReadPlan.bindDirect(projected(List.of(1, 0), false), intent()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void protectedReadUsesTheSelectedSnapshotAndRefusesAColumnMask() {
        var original = projected(List.of(1, 2), false);
        var accepted = accepted(5);
        assertThat(NativeOfficialIndexReadCodec.inspect(OfficialRankedReadPlan.bind(
                relation(original, false), accepted, intent()))).isEqualTo(intent());
        assertThatThrownBy(() -> OfficialRankedReadPlan.bind(relation(original, true), accepted, intent()))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> OfficialRankedReadPlan.bind(relation(original, false), accepted(6), intent()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void oneStageRetainsTheExactLiveOwnerAndBoundColumns() {
        var closed = new AtomicBoolean();
        var session = session(authority(closed));
        var original = projected(List.of(1, 2), false);
        var stage = OfficialRankedReadPlan.stage(session, relation(original, false), accepted(5), intent(),
                PlanFragmentFixture.dummyFragment());
        var columns = List.of("id", "body", "_score");
        var compiled = stage.compile(session, columns);
        assertThat(NativeOfficialIndexReadCodec.inspect(compiled.plan())).isEqualTo(intent());
        assertThat(stage.bound(session, compiled).operatorBindings()).isEmpty();
        assertThat(new StageNode(0, stage, 1, "OUTPUT", List.of()).stagePlan()).isSameAs(stage);
        assertThatThrownBy(() -> new StageNode(1, stage, 1, "OUTPUT", List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> stage.compile(session(authority(new AtomicBoolean())), columns))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> stage.compile(session, List.of("id", "_score")))
                .isInstanceOf(IllegalArgumentException.class);
        closed.set(true);
        assertThatThrownBy(() -> stage.bound(session, compiled)).isInstanceOf(IllegalArgumentException.class);
    }

    private static QuerySession session(ConnectorQueryAuthority authority) {
        var actor = new UserIdentity("reader", Set.of(), Map.of(), Instant.EPOCH);
        return new QuerySession("original-query", Map.of(), actor, "tenant", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()).withQueryAuthority(authority);
    }

    private static ConnectorQueryAuthority authority(AtomicBoolean closed) {
        return new ConnectorQueryAuthority() {
            @Override public String queryId() { return "original-query"; }
            @Override public boolean isClosed() { return closed.get(); }
            @Override public void requireDrained() {}
            @Override public ConnectorQueryOperation enterOperation() { return () -> {}; }
        };
    }

    private static AuthorizedRelation relation(Plan original, boolean masked) {
        var originalSchema = original.getRelations(0).getRoot().getInput().getProject().getInput()
                .getRead().getBaseSchema();
        var snapshot = accepted(5);
        var identity = new TableIdentity("LANCE", snapshot.tableId(), snapshot.datasetUri(),
                HexFormat.of().formatHex(snapshot.schemaSha256()));
        var table = new ConnectorTableMetadata(new SchemaTableName("db", "documents"),
                List.of("other", "id", "body"),
                List.of(new ConnectorTableMetadata.Column("other", PangrovaType.VARCHAR),
                        new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                        new ConnectorTableMetadata.Column("body", PangrovaType.VARCHAR)), Map.of());
        var handle = new ConnectorTableHandle() {
            @Override
            public Optional<TableIdentity> tableIdentity() { return Optional.of(identity); }
        };
        var selected = new ConnectorReadSelection(handle,
                new ConnectorTableReadMetadata(table, TableDeclarationEvidence.EXACT),
                new TableStatistics(7, -1, -1, Map.of()), ReadSnapshotState.SNAPSHOT, OptionalLong.of(5),
                "retained-source", Optional.empty(), Optional.empty(), Optional.empty());
        var source = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "db", "documents")), Constraint.EMPTY, table.columns(), Optional.of(selected));
        var columns = List.of("id", "body");
        byte[] bytes = original.toByteArray();
        var graph = new AuthorizedStageGraph(org.pangrova.planner.enums.StageTerminalPurpose.RELATIONAL_EXPORT,
                List.of(new AuthorizedStageGraph.SerializedStage(0, 1, "OUTPUT",
                        new SerializedPlanFragment(bytes, List.of(), List.of()), List.of(source), columns,
                        List.of(), List.of(), 0, 0)), List.of());
        var policies = new PolicySnapshot(Optional.empty(), Map.of("other", Optional.empty(),
                "id", Optional.empty(), "body", masked ? Optional.of("NULL") : Optional.empty()));
        return new AuthorizedRelation(bytes, List.of(source), columns, List.of("BIGINT", "VARCHAR"),
                "a".repeat(64), true, Map.of(source.qualifiedName(), originalSchema.toByteArray()),
                Map.of(source.qualifiedName(), policies), graph);
    }

    private static AcceptedSourceSnapshot accepted(long version) {
        String membership = "b".repeat(64);
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "original", 4),
                "tenant", "original-table", 1, "s3://data/documents", version,
                "_pangrova/prepared/" + membership + ".manifest", new byte[32], new byte[32], 8,
                "V2", membership, 4, "c".repeat(64));
    }

    private static Plan projected(List<Integer> ordinals, boolean filtered) {
        var text = Type.newBuilder().setString(Type.String.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE));
        return projected(ordinals, filtered, text);
    }

    private static Plan projected(List<Integer> ordinals, boolean filtered, Type.Builder searched) {
        var string = Type.newBuilder().setString(Type.String.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE));
        var number = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE));
        var schema = NamedStruct.newBuilder().addAllNames(List.of("other", "id", "body"))
                .setStruct(Type.Struct.newBuilder().addTypes(string).addTypes(number).addTypes(searched));
        var named = ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "db", "documents"));
        var original = ReadRel.newBuilder().setBaseSchema(schema).setNamedTable(named);
        if (filtered) {
            original.setFilter(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setBoolean(true)));
        }
        var project = ProjectRel.newBuilder().setInput(Rel.newBuilder().setRead(original))
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addAllOutputMapping(ordinals)));
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build()).addRelations(
                PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(Rel.newBuilder().setProject(project))
                        .addAllNames(List.of("id", "body")))).build();
    }

    private static LanceOfficialIndexReadIntent intent() {
        var spec = LanceOfficialIndexSpec.newBuilder().setRowDomain(
                        LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID)
                .setText(LanceUtf8Bm25Spec.newBuilder().setTokenizerProfile(
                        LanceBm25TokenizerProfile.LANCE_BM25_TOKENIZER_PROFILE_SIMPLE_ENGLISH_15));
        return LanceOfficialIndexReadIntent.newBuilder().setSourceId("lake.db.documents")
                .setFieldId(4).setFieldName("body").setSpec(spec)
                .setQuery(LanceOfficialIndexQuery.newBuilder().setText(
                        LanceOfficialBm25MatchQuery.newBuilder().setText("orchid").setLimit(4)))
                .addAllPhysicalProjection(List.of("id", "body")).build();
    }
}
