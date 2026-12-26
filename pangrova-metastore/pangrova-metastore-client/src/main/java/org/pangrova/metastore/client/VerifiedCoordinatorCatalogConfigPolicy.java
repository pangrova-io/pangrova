package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy;

import java.util.Objects;

/** Authenticated current provider policy, paired with the exact existing bounded catalog workflow. */
@Internal
public final class VerifiedCoordinatorCatalogConfigPolicy {
    private final CoordinatorCatalogConfigPolicy observation;
    private final MetaCallDeadline workflow;

    VerifiedCoordinatorCatalogConfigPolicy(CoordinatorCatalogConfigPolicy observation, MetaCallDeadline workflow) {
        this.observation = Objects.requireNonNull(observation);
        this.workflow = Objects.requireNonNull(workflow);
    }

    public CoordinatorCatalogConfigPolicy observation() {
        return observation;
    }

    public void requireLive() {
        workflow.requireLive();
    }

    boolean sameWorkflow(VerifiedCoordinatorCatalogConfigPolicy another) {
        return workflow == another.workflow;
    }
}
