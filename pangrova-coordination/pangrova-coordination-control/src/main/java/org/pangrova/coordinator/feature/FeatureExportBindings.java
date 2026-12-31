package org.pangrova.coordinator.feature;

import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;

import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Immutable model, retrieval and result-column bindings for one governed export. Every entry was
 * already resolved and verified by its own owning authority under the original authenticated
 * tenant, principal and deadline; this value only carries those exact observations.
 */
public record FeatureExportBindings(Map<Integer, BoundExecutionPlan> stages, List<ModelSnapshot> models) {

    /** An export whose stage graph declares no model, retrieval or model-derived result column. */
    public static final FeatureExportBindings NONE = new FeatureExportBindings(Map.of(), List.of());

    public FeatureExportBindings {
        Objects.requireNonNull(stages, "stages");
        Objects.requireNonNull(models, "models");
        stages = Map.copyOf(stages);
        models = List.copyOf(models.stream().sorted(Comparator.comparing(ModelSnapshot::logicalName)).toList());
        stages.forEach((stageId, plan) -> {
            if (stageId == null || stageId < 0 || plan == null || plan.planBytes().length == 0) {
                throw new IllegalArgumentException(
                        "Resolved export stage bindings require exact stage ids and canonical plans");
            }
        });
        var bound = new TreeMap<String, org.pangrova.protocol.v2.VersionedRef>();
        stages.values().forEach(plan -> plan.operatorBindings().stream()
                .filter(OperatorBinding::hasModel)
                .forEach(binding -> {
                    var ref = binding.getModel().getModel();
                    var prior = bound.putIfAbsent(ref.getId(), ref);
                    if (prior != null && !prior.equals(ref)) {
                        throw new IllegalArgumentException(
                                "Resolved export bindings disagree on model identity: " + ref.getId());
                    }
                }));
        // Both sides of the frozen contract stay together: a stage binding without its immutable
        // model identity, or an identity no stage invokes, cannot be replayed by the Worker.
        var observed = new TreeSet<>(models.stream().map(ModelSnapshot::logicalName).toList());
        if (observed.size() != models.size() || !observed.equals(bound.keySet())) {
            throw new IllegalArgumentException(
                    "Resolved export model snapshots differ from their exact bound model set");
        }
        for (var model : models) {
            var ref = bound.get(model.logicalName());
            if (!model.deploymentVersion().equals(ref.getVersion())
                    || !model.signature().equals(
                            HexFormat.of().formatHex(ref.getSignatureSha256().toByteArray()))) {
                throw new IllegalArgumentException(
                        "Resolved export model snapshot is not the bound deployment: " + model.logicalName());
            }
        }
    }
}
