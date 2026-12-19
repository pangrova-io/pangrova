package org.pangrova.planner.analysis;

import org.apache.calcite.rel.RelNode;
import org.pangrova.planner.optimization.OptimizationContext;
import org.pangrova.planner.optimization.OptimizationPass;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Runs the pluggable optimization pipeline (HEP + CBO passes). Failures stop compilation before task dispatch.
 */
final class PlanOptimizationRunner {

    private static final Logger LOG = LoggerFactory.getLogger(PlanOptimizationRunner.class);

    private final List<OptimizationPass> optimizationPasses;
    private final OptimizationContext optimizationContext;

    PlanOptimizationRunner(List<OptimizationPass> optimizationPasses,
                           OptimizationContext optimizationContext) {
        this.optimizationPasses = optimizationPasses;
        this.optimizationContext = optimizationContext;
    }

    RelNode optimize(RelNode relNode) {
        RelNode current = relNode;
        for (OptimizationPass pass : optimizationPasses) {
            if (pass.isApplicable(current, optimizationContext)) {
                LOG.debug("event=optimization_pass_start pass={}", pass.name());
                current = pass.optimize(current, optimizationContext);
            }
        }
        return current;
    }

}
