package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;
import org.pangrova.coordinator.feature.DatasetPhysicalServingPolicy;

import java.util.Objects;
import java.util.Optional;

/** Already verified independent role policies carried immutably into the original query owner. */
record CoordinatorQueryReleasePolicies(Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites,
        Optional<DatasetPhysicalServingPolicy> datasetPhysicalServing) {
    CoordinatorQueryReleasePolicies {
        Objects.requireNonNull(synchronousGeneratedWrites);
        Objects.requireNonNull(datasetPhysicalServing);
    }

    static CoordinatorQueryReleasePolicies unavailable() {
        return new CoordinatorQueryReleasePolicies(Optional.empty(), Optional.empty());
    }
}
