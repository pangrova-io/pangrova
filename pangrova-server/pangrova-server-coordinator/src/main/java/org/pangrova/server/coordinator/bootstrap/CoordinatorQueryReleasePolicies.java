package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;
import org.pangrova.coordinator.feature.DatasetPhysicalServingPolicy;
import org.pangrova.coordinator.feature.TrainingDatasetReadService.HistoryReadRole;
import org.pangrova.protocol.catalog.LanceGeneratedSourceQualification;
import org.pangrova.protocol.catalog.LanceOssSelectedReadQualification;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification;
import org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Already verified independent role policies carried immutably into the original query owner. */
record CoordinatorQueryReleasePolicies(Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites,
        Optional<DatasetPhysicalServingPolicy> datasetPhysicalServing,
        Optional<HistoryReadRole> retainedRealtimeHistory,
        TrustedRealtimeEventRelease.Roles realtimeEvents, Optional<GeneratedSourceRole> generatedSource,
        List<TrustedExternalLanceRegistration.Enrollment> externalRegistrations,
        TrustedExternalTableMetadataRelease.Roles externalMetadata, Optional<TrustedExactStageRelease> exactStage,
        Optional<LanceOssSelectedReadQualification> selectedOssPartition,
        Optional<PaimonOssLogicalReadQualification> paimonOssLogicalRead,
        Optional<org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole> retainedOssBlob,
        Optional<org.pangrova.server.bootstrap.VerifiedDatasetDeployment.ScalarPublication> scalarPublication,
        Optional<org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole> scalarRead,
        Optional<org.pangrova.server.bootstrap.VerifiedDatasetDeployment.SearchPublication> searchPublication,
        Optional<org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole> searchRead,
        Optional<PaimonSnapshotHistoryQualification> paimonSnapshotHistory) {
    CoordinatorQueryReleasePolicies {
        Objects.requireNonNull(synchronousGeneratedWrites);
        Objects.requireNonNull(datasetPhysicalServing);
        Objects.requireNonNull(retainedRealtimeHistory);
        Objects.requireNonNull(realtimeEvents);
        Objects.requireNonNull(generatedSource);
        externalRegistrations = List.copyOf(externalRegistrations);
        Objects.requireNonNull(externalMetadata);
        Objects.requireNonNull(exactStage);
        Objects.requireNonNull(selectedOssPartition);
        Objects.requireNonNull(paimonOssLogicalRead);
        Objects.requireNonNull(paimonSnapshotHistory);
        Objects.requireNonNull(scalarPublication);
        Objects.requireNonNull(searchPublication);
        searchRead.ifPresent(org.pangrova.server.bootstrap.VerifiedDatasetDeployment::searchWorkerId);
        scalarRead.ifPresent(org.pangrova.server.bootstrap.VerifiedDatasetDeployment::scalarReadWorkerId);
        Objects.requireNonNull(retainedOssBlob);
    }

    CoordinatorQueryReleasePolicies(Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites,
            Optional<DatasetPhysicalServingPolicy> datasetPhysicalServing,
            Optional<HistoryReadRole> retainedRealtimeHistory,
            TrustedRealtimeEventRelease.Roles realtimeEvents, Optional<GeneratedSourceRole> generatedSource,
            Optional<TrustedExternalLanceRegistration.Enrollment> externalRegistration) {
        this(synchronousGeneratedWrites, datasetPhysicalServing, retainedRealtimeHistory, realtimeEvents,
                generatedSource, externalRegistration.stream().toList(),
                TrustedExternalTableMetadataRelease.unavailable().resolve(java.util.stream.Stream.empty()),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    CoordinatorQueryReleasePolicies(Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites,
            Optional<DatasetPhysicalServingPolicy> datasetPhysicalServing,
            Optional<HistoryReadRole> retainedRealtimeHistory, TrustedRealtimeEventRelease.Roles realtimeEvents,
            Optional<GeneratedSourceRole> generatedSource) {
        this(synchronousGeneratedWrites, datasetPhysicalServing, retainedRealtimeHistory, realtimeEvents,
                generatedSource, Optional.empty());
    }

    CoordinatorQueryReleasePolicies(Optional<SynchronousGeneratedWritePolicy> synchronousGeneratedWrites,
            Optional<DatasetPhysicalServingPolicy> datasetPhysicalServing,
            Optional<HistoryReadRole> retainedRealtimeHistory, TrustedRealtimeEventRelease.Roles realtimeEvents) {
        this(synchronousGeneratedWrites, datasetPhysicalServing, retainedRealtimeHistory, realtimeEvents,
                Optional.empty());
    }

    /** Keeps separately observed startup artifact identity and signed original role provenance. */
    record GeneratedSourceRole(String observedCoordinatorSha256, LanceGeneratedSourceQualification qualification) {
        GeneratedSourceRole {
            Objects.requireNonNull(qualification).requireCoordinator(observedCoordinatorSha256);
        }

        void install(NativeDatasetControlBootstrap controls) {
            controls.installGeneratedSource(observedCoordinatorSha256, qualification);
        }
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
