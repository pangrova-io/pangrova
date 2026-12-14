package org.pangrova.planner.analysis;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.planner.enums.StageTerminalPurpose;

import org.junit.jupiter.api.Test;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AuthorizedRelationTest {

    @Test
    void copiesEveryMutableInputAndReturnedWireValue() {
        byte[] plan = {1};
        byte[] schema = {2};
        List<String> names = new ArrayList<>(List.of("id"));
        Map<String, byte[]> schemas = new HashMap<>(Map.of("catalog.schema.orders", schema));
        Map<String, PolicySnapshot> observations = new HashMap<>(
                Map.of("catalog.schema.orders", PolicySnapshot.empty()));
        var relation = new AuthorizedRelation(plan, List.of(), names, List.of("BIGINT"),
                "digest", true, schemas, observations, graph());
        plan[0] = 3;
        schema[0] = 4;
        names.set(0, "changed");
        schemas.clear();
        observations.clear();
        relation.planBytes()[0] = 5;
        relation.sourceSchemas().get("catalog.schema.orders")[0] = 6;
        relation.requireSourceSchema("catalog.schema.orders")[0] = 7;
        assertThat(relation.requireSourceSchema("catalog.schema.orders")).containsExactly((byte) 2);
        assertThat(relation.sourceSchemaNames()).containsExactly("catalog.schema.orders");
        assertThatThrownBy(() -> relation.sourceSchemaNames().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> relation.requireSourceSchema("catalog.schema.other"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Missing authorized source schema");
        assertThat(relation.planBytes()).containsExactly((byte) 1);
        assertThat(relation.sourceSchemas().get("catalog.schema.orders")).containsExactly((byte) 2);
        assertThat(relation.outputNames()).containsExactly("id");
        assertThat(relation.observedPolicies()).containsOnlyKeys("catalog.schema.orders");
        assertThatThrownBy(() -> relation.outputNames().add("other"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void rejectsMissingPlanOrMismatchedOutputTypes() {
        assertThatThrownBy(() -> new AuthorizedRelation(new byte[0], List.of(), List.of(), List.of(),
                "digest", true, Map.of(), Map.of(), graph())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AuthorizedRelation(new byte[] {1}, List.of(), List.of("id"), List.of(),
                "digest", true, Map.of(), Map.of(), graph())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void returnsAllProtectedReadsInCanonicalOrderWithTheirActualPolicy() {
        var first = source("a");
        var last = source("z");
        var filter = new PolicySnapshot(Optional.of("id > 5"), Map.of("id", Optional.empty()));
        var mask = new PolicySnapshot(Optional.empty(), Map.of("id", Optional.of("id + 1")));
        var compiled = compiled(List.of(last, first),
                Map.of(first.qualifiedName(), filter, last.qualifiedName(), mask));
        var permissions = compiled.requireReadPermissions();
        assertThat(permissions).extracting(permission -> permission.table().table()).containsExactly("a", "z");
        assertThat(permissions).extracting(permission -> permission.observedPolicy()).containsExactly(filter, mask);
    }

    @Test
    void refusesMissingExtraOrAmbiguousSourceEvidence() {
        var source = source("a");
        var mask = new PolicySnapshot(Optional.empty(), Map.of("id", Optional.empty()));
        var exact = Map.of(source.qualifiedName(), mask);
        var incomplete = Map.of(source.qualifiedName(), PolicySnapshot.empty());
        var extra = Map.of(source.qualifiedName(), mask, "cat.schema.extra", mask);
        for (var invalid : List.of(compiled(List.of(source), Map.of()), compiled(List.of(source), extra),
                compiled(List.of(source), incomplete), compiled(List.of(source, source), exact))) {
            assertThatThrownBy(invalid::requireReadPermissions)
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        }
    }

    private static SplitSourceDescriptor source(String table) {
        return new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("cat", "schema", table)), org.pangrova.connector.api.metadata.Constraint.EMPTY, List.of("id"), Optional.empty());
    }

    private static AuthorizedRelation compiled(List<SplitSourceDescriptor> sources,
            Map<String, PolicySnapshot> policies) {
        return new AuthorizedRelation(new byte[] {1}, sources, List.of("id"), List.of("BIGINT"),
                "digest", false, Map.of(), policies, graph());
    }

    private static AuthorizedStageGraph graph() {
        var schema = NamedStruct.newBuilder().addNames("id")
                .setStruct(Type.Struct.newBuilder().addTypes(Type.newBuilder()
                        .setI64(Type.I64.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))).build();
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addNames("orders"))).build();
        var plan = Plan.newBuilder().addRelations(PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().setInput(read).addNames("id"))).build();
        return new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT,
                List.of(new AuthorizedStageGraph.SerializedStage(
                    0, 1, "OUTPUT", new SerializedPlanFragment(plan.toByteArray(), List.of(), List.of()),
                List.of(), List.of("id"), List.of(), List.of(), 0, 0)), List.of());
    }
}
