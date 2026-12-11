package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;
import org.pangrova.coordinator.feature.DatasetPhysicalServingPolicy;

import java.util.Objects;
import java.util.Optional;

/** Already verified independent role policies carried immutably into the original query owner. */
record CoordinatorQueryReleasePolicies(Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites,
        Optional<DatasetPhysicalServingPolicy> datasetPhysicalServing,
        Optional<org.pangrova.coordinator.feature.TrainingDatasetReadService.HistoryReadRole> retainedRealtimeHistory) {
    CoordinatorQueryReleasePolicies {
        Objects.requireNonNull(synchronousGeneratedWrites);
        Objects.requireNonNull(datasetPhysicalServing);
        Objects.requireNonNull(retainedRealtimeHistory);
    }

    CoordinatorQueryReleasePolicies(Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites,
            Optional<DatasetPhysicalServingPolicy> datasetPhysicalServing) {
        this(synchronousGeneratedWrites, datasetPhysicalServing, Optional.empty());
    }

    static CoordinatorQueryReleasePolicies unavailable() {
        return new CoordinatorQueryReleasePolicies(Optional.empty(), Optional.empty());
    }
}
