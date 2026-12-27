package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy;

import java.util.Objects;

/** Authenticated current provider policy, paired with the exact existing bounded catalog workflow. */
@Internal
public final class VerifiedCoordinatorCatalogConfigPolicy {
    private final CoordinatorCatalogConfigPolicy observation;
    private final MetaCallDeadline workflow;

    VerifiedCoordinatorCatalogConfigPolicy(CoordinatorCatalogConfigPolicy observation, MetaCallDeadline workflow) {
        this.observation = MetaWireCodec.snapshot(observation, CoordinatorCatalogConfigPolicy.parser());
        this.workflow = Objects.requireNonNull(workflow);
    }

    public CoordinatorCatalogConfigPolicy observation() {
        return observation.toBuilder().build();
    }

    public void requireLive() {
        workflow.requireLive();
    }

    boolean sameWorkflow(VerifiedCoordinatorCatalogConfigPolicy another) {
        return workflow == another.workflow;
    }
}
