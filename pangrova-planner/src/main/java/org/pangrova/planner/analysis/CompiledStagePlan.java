package org.pangrova.planner.analysis;

import io.substrait.proto.Plan;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.api.invocation.AiInvocationPlanHint;
import org.pangrova.planner.api.retrieval.RetrievalTopKPlanHint;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.capability.CapabilityIdentities;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.retrieval.FullTextRetrievalMarkers;

import java.util.List;
import java.util.Objects;

/** The canonical in-memory Substrait plan through live stage preparation. */
@Internal
public record CompiledStagePlan(Plan plan, List<RetrievalTopKPlanHint> retrievalTopKHints,
                                List<AiInvocationPlanHint> aiInvocationHints,
                                boolean requiresFullTextResolution) {
    public CompiledStagePlan {
        Objects.requireNonNull(plan, "plan");
        retrievalTopKHints = List.copyOf(retrievalTopKHints);
        aiInvocationHints = List.copyOf(aiInvocationHints);
        if (requiresFullTextResolution && retrievalTopKHints.size() != 1) {
            throw new IllegalArgumentException("Full-text producer must retain one typed retrieval hint");
        }
    }

    public CompiledStagePlan(Plan plan, List<RetrievalTopKPlanHint> retrievalTopKHints,
                             List<AiInvocationPlanHint> aiInvocationHints) {
        this(plan, retrievalTopKHints, aiInvocationHints, false);
    }

    /** Keeps the compiler's operation intents when the runtime binds an exchange. */
    public CompiledStagePlan withPlan(Plan boundPlan) {
        return new CompiledStagePlan(boundPlan, retrievalTopKHints, aiInvocationHints, requiresFullTextResolution);
    }

    /** Verifies the mandatory Native BM25 binding and absence of executable logical markers. */
    public void requireResolvedFullText(BoundExecutionPlan bound) {
        if (!requiresFullTextResolution) {
            return;
        }
        FullTextRetrievalMarkers.requireResolved(bound.planBytes());
        if (bound.operatorBindings().stream().noneMatch(operator -> operator.getArtifactsCount() > 0
                && CapabilityIdentities.matches(operator.getCapability(),
                        BuiltInCapabilityCatalog.bm25RetrievalPlanRef()))) {
            throw new IllegalArgumentException("Full-text producer has no bound Native BM25 artifact");
        }
    }

    /** Materializes wire bytes only for plans that require no deferred full-text binding. */
    public SerializedPlanFragment serialize() {
        if (requiresFullTextResolution) {
            throw new IllegalStateException("Unbound full-text producer cannot be serialized for execution");
        }
        return new SerializedPlanFragment(plan.toByteArray(), retrievalTopKHints, aiInvocationHints);
    }
}
