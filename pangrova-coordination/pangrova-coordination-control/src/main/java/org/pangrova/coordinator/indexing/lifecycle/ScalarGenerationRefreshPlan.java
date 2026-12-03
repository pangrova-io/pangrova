package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.coordinator.exception.ScalarPublicationMetadataInvalidException;
import org.pangrova.persistence.indexing.api.enums.ScalarGenerationCoverageState;
import org.pangrova.coordinator.enums.ScalarSourceObservation;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.connector.IndexSourceSelection;
import org.pangrova.coordinator.indexing.ScalarSelectedSource;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** One exact target inventory and optional proved immutable base mapping reuse. */
record ScalarGenerationRefreshPlan(ScalarSelectedSource target, List<DataFileInfo> buildFiles,
        List<String> removedFiles, boolean reuse, int expectedObjects) {

    static boolean destructiveReuseCandidate(IndexDescriptor descriptor) {
        return !descriptor.indexType().requiresNativeArtifact() && descriptor.state() == IndexState.STALE
                && "source_delete_commit".equals(descriptor.staleReason());
    }

    static ScalarGenerationRefreshPlan select(IndexMetadataStore store, IndexDescriptor descriptor,
            IndexRefreshInput input, ConnectorAccessorResolver accessors) {
        var selected = accessors.selectScalarSource(
                descriptor.withBuildSnapshotId(input.sourceSnapshot(), descriptor.updatedAt()));
        var target = ScalarPublicationSource.capture(descriptor, accessors, selected);
        var active = store.findActiveIndexGeneration(descriptor.indexId()).orElse(null);
        var observation = ScalarPublicationSource.observe(descriptor, active, target);
        if (observation == ScalarSourceObservation.UNQUALIFIED) {
            throw new GenerationSourceUnqualifiedException("Scalar replacement cannot inherit another source owner");
        }
        if (observation != ScalarSourceObservation.QUALIFIED) {
            throw new IllegalStateException("Scalar replacement source owner evidence is unavailable");
        }
        var files = accessors.selectedScalarFiles(descriptor.catalogName(), selected);
        requireEmptyAuthority(descriptor, input, accessors, active, selected, files);
        var replacement = new ScalarGenerationRefreshPlan(target, files, List.of(), false, files.size());
        if (input.forceReplacement()
                || (descriptor.state() != IndexState.READY && !destructiveReuseCandidate(descriptor))) {
            return replacement;
        }
        if (active == null || active.generation() != descriptor.generation()
                || active.sourceSnapshot().isBlank() || active.sourceSnapshot().equals(input.sourceSnapshot())) {
            return replacement;
        }
        var metadata = accessors.resolveSnapshotAwareMetadata(
                descriptor.catalogName(), descriptor.schemaName(), descriptor.tableName());
        if (metadata == null) return replacement;
        var prior = ScalarPublicationSource.retained(descriptor, active, accessors, metadata).orElse(null);
        if (prior == null || !ScalarPublicationSource.sameReusableOwner(prior, selected)) {
            return replacement;
        }
        try {
            if (metadata.relation(active.sourceSnapshot(), input.sourceSnapshot()) != SnapshotRelation.LEFT_ANCESTOR) {
                return replacement;
            }
            return compareInventories(store, descriptor, active, input, accessors, prior, replacement);
        } catch (SnapshotExpiredException expired) {
            return replacement;
        }
    }

    private static void requireEmptyAuthority(IndexDescriptor descriptor,
            IndexRefreshInput input, ConnectorAccessorResolver accessors,
            IndexGenerationManifest active,
            ConnectorReadSelection target, List<DataFileInfo> files) {
        if ((input.emptySource().isPresent() || (active != null && active.sourceSnapshot().isBlank()))
                && !ScalarPublicationSource.matchesEmptyBase(descriptor, active, accessors, target)) {
            throw new IllegalStateException("Empty index publication has no selected source authority");
        }
        if (input.emptySource().isPresent()
                && (!IndexSourceSelection.sameSelection(input.emptySource().orElseThrow(), target)
                    || !files.isEmpty())) {
            throw new IllegalStateException("Selected empty source changed during replacement");
        }
    }

    private static ScalarGenerationRefreshPlan compareInventories(IndexMetadataStore store,
            IndexDescriptor descriptor, IndexGenerationManifest active, IndexRefreshInput input,
            ConnectorAccessorResolver accessors, ConnectorReadSelection prior,
            ScalarGenerationRefreshPlan replacement) {
        var files = replacement.buildFiles();
        var oldFiles = byPath(accessors.selectedScalarFiles(descriptor.catalogName(), prior));
        var newFiles = byPath(files);
        var proof = store.inspectScalarGeneration(active);
        if (proof.state() == ScalarGenerationCoverageState.OBSERVATION_CHANGED) {
            throw new IllegalStateException("Scalar base publication changed during refresh");
        }
        var priorRows = oldFiles.values().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                DataFileInfo::filePath, DataFileInfo::rowCount));
        if (!proof.verifiesExactCoverage(priorRows)) {
            throw new ScalarPublicationMetadataInvalidException();
        }
        var added = files.stream().filter(file -> !file.equals(oldFiles.get(file.filePath()))).toList();
        var removed = oldFiles.keySet().stream()
                .filter(path -> !oldFiles.get(path).equals(newFiles.get(path))).sorted().toList();
        if (!new HashSet<>(added).equals(new HashSet<>(input.addedFiles()))
                || !new HashSet<>(removed).equals(new HashSet<>(input.removedFiles()))) {
            return replacement;
        }
        Set<String> removedPaths = Set.copyOf(removed);
        var retained = oldFiles.values().stream()
                .filter(file -> !removedPaths.contains(file.filePath())).toList();
        // Connector-specific proof may be stronger than an immutable file
        // namespace (e.g. Paimon append-only raw metadata equality).
        if (retained.isEmpty() || !qualifiesReuse(descriptor, accessors, prior, replacement,
                List.copyOf(oldFiles.values()), retained)) {
            return replacement;
        }
        return new ScalarGenerationRefreshPlan(replacement.target(), added, removed, true, files.size());
    }

    private static boolean qualifiesReuse(IndexDescriptor descriptor, ConnectorAccessorResolver accessors,
            ConnectorReadSelection prior, ScalarGenerationRefreshPlan replacement,
            List<DataFileInfo> priorFiles, List<DataFileInfo> retained) {
        return destructiveReuseCandidate(descriptor)
                ? accessors.canReuseScalarMappingValuesAfterDelete(descriptor.catalogName(), prior,
                        replacement.target().selection(), priorFiles, replacement.buildFiles(), retained)
                : accessors.canReuseScalarMappingValues(descriptor.catalogName(), prior,
                        replacement.target().selection(), priorFiles, replacement.buildFiles(), retained);
    }

    private static Map<String, DataFileInfo> byPath(List<DataFileInfo> files) {
        var result = new HashMap<String, DataFileInfo>();
        for (var file : files) {
            if (result.put(file.filePath(), file) != null) {
                throw new IllegalStateException("Duplicate file in scalar refresh inventory");
            }
        }
        return Map.copyOf(result);
    }
}
