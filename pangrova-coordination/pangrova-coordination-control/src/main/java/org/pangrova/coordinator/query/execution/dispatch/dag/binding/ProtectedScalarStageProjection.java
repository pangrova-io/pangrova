package org.pangrova.coordinator.query.execution.dispatch.dag.binding;

import java.util.List;
import org.pangrova.planner.generation.PhysicalRowLocatorProjection;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;

/** Physical liveness of the original single-output, already authorized SQL plan.
 * Source identity, filters, nontrivial computations, types and output ordinals
 * remain in the plan. The Worker independently proves the final RLS contract. */
final class ProtectedScalarStageProjection {
    private ProtectedScalarStageProjection() {}
    static BoundExecutionPlan narrow(BoundExecutionPlan original) {
        final io.substrait.proto.Plan p;
        try { p = SubstraitPlanCodec.parse(original.planBytes()); }
        catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed original protected scalar plan", invalid);
        }
        if (p.getRelationsCount() != 1 || !p.getRelations(0).hasRoot() || !original.operatorBindings().isEmpty()) {
            throw new SecurityException("Expected the original protected scalar query");
        }
        var root = p.getRelations(0).getRoot();
        if (SubstraitRelationLayout.rootSchema(root).getStruct().getTypesCount() != 1) {
            throw new SecurityException("Protected scalar output has a different schema");
        }
        var projected = PhysicalRowLocatorProjection.narrow(root, List.of(0));
        // Not all shapes support narrowing; no fallback grants physical Blob IO.
        // A pre-pruned plan may proceed unchanged; an over-wide plan is denied by
        // the exact Worker projection check before a source object is opened.
        if (projected.isEmpty()) return original;
        var updated = p.toBuilder().setRelations(0,p.getRelations(0).toBuilder().setRoot(projected.orElseThrow())).build();
        return new BoundExecutionPlan(updated.toByteArray(), original.operatorBindings(), original.resultColumnTypes());
    }
}
