package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;
import org.pangrova.coordinator.feature.DatasetPhysicalServingPolicy;
import org.pangrova.coordinator.feature.TrainingDatasetReadService.HistoryReadRole;

import java.util.Objects;
import java.util.Optional;

/** Already verified independent role policies carried immutably into the original query owner. */
record CoordinatorQueryReleasePolicies(Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites,
        Optional<DatasetPhysicalServingPolicy> datasetPhysicalServing,
        Optional<HistoryReadRole> retainedRealtimeHistory,
        TrustedRealtimeEventRelease.Roles realtimeEvents) {
    CoordinatorQueryReleasePolicies {
        Objects.requireNonNull(synchronousGeneratedWrites);
        Objects.requireNonNull(datasetPhysicalServing);
        Objects.requireNonNull(retainedRealtimeHistory);
        Objects.requireNonNull(realtimeEvents);
    }

    CoordinatorQueryReleasePolicies(Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites,
            Optional<DatasetPhysicalServingPolicy> datasetPhysicalServing,
            Optional<HistoryReadRole> retainedRealtimeHistory) {
        this(synchronousGeneratedWrites, datasetPhysicalServing, retainedRealtimeHistory,
                TrustedRealtimeEventRelease.Roles.unavailable());
    }

    CoordinatorQueryReleasePolicies(Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites,
            Optional<DatasetPhysicalServingPolicy> datasetPhysicalServing) {
        this(synchronousGeneratedWrites, datasetPhysicalServing, Optional.empty());
    }

    static CoordinatorQueryReleasePolicies unavailable() {
        return new CoordinatorQueryReleasePolicies(Optional.empty(), Optional.empty());
    }
}
