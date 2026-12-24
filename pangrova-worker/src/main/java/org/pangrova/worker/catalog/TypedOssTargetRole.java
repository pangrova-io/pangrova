package org.pangrova.worker.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TrainingReadDetail;
import org.pangrova.protocol.v2.TabularOutputCohort;

import java.util.Locale;
import java.util.Optional;
import java.util.Set;

/** One independently signed provider-pair role; configuration alone is not a native storage grant. */
public record TypedOssTargetRole(String workerId, String inventorySha256, Set<String> sourceProviders,
                                 boolean icebergOssSource) {
    public TypedOssTargetRole(String workerId, String inventorySha256, Set<String> sourceProviders) {
        this(workerId, inventorySha256, sourceProviders, false);
    }
    public TypedOssTargetRole {
        sourceProviders = Set.copyOf(sourceProviders);
        if (!workerId.matches("[A-Za-z0-9._-]{1,128}") || !Sha256Digests.isSha256Hex(inventorySha256)
                || (sourceProviders.isEmpty() && !icebergOssSource)
                || !Set.of("iceberg", "paimon", "lance").containsAll(sourceProviders)) {
            throw new IllegalArgumentException("Invalid independently signed typed OSS target Worker");
        }
    }

    @Override
    public Set<String> sourceProviders() { return Set.copyOf(sourceProviders); }

    /** Worker registration must advertise exactly the independently observed Native inventory. */
    public void requireInventory(String actualWorker, String advertised) {
        if (!workerId.equals(actualWorker) || !Sha256Digests.matchesSha256(
                org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(advertised).toByteArray(),
                inventorySha256)) {
            throw new IllegalStateException("Typed OSS target Worker differs from its signed deployment");
        }
    }

    /** Only the original scoped, ordered typed export/read. Never ordinary OSS scan, mutation or private fallback. */
    boolean permits(TaskRequest request, Optional<TrainingReadDetail> trainingRead) {
        if (sourceProviders.isEmpty()) return false;
        var outputs = request.getOperatorBindingsList().stream().map(binding -> binding.getOutputArtifact())
                .filter(output -> output.hasStorageAuthority()
                        && ArtifactStorageAuthorityContract.isOssCandidate(output.getStorageAuthority())).toList();
        var ossRead = trainingRead.filter(read -> read.hasStorageAuthority()
                && ArtifactStorageAuthorityContract.isOssCandidate(read.getStorageAuthority()));
        if (ossRead.isPresent()) {
            return outputs.isEmpty() && request.getTaskKind() == TaskKind.TASK_KIND_READ
                    && request.getSplitsCount() == 0 && request.getOperatorBindingsCount() == 0
                    && !request.getExecutionOptions().hasWrite()
                    && ossRead.orElseThrow().getSourceLogicalTypesCount() != 0;
        }
        if (outputs.size() != 1 || request.getOperatorBindingsList().stream()
                .filter(OperatorBinding::hasOutputArtifact).count() != 1
                || request.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_EXPORT
                || request.getExecutionOptions().hasWrite() || request.getExchangeInputsCount() != 0) return false;
        var out = outputs.get(0);
        if (!out.getArtifactType().equals("TABULAR_EXPORT") || !out.hasTabularOutputSchema()
                || out.getTabularOutputLogicalTypesCount() == 0
                || out.getTabularOutputCohort() != TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1) {
            return false;
        }
        org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(
                out.getTabularOutputSchema(), out.getTabularOutputLogicalTypesList());
        // An empty retained source has no provider I/O. The original Coordinator still owns
        // the typed stage, its frozen source identity and exact destination admission.
        if (request.getSplitsCount() == 0) return true;
        var first = request.getSplits(0);
        return first.hasCatalog() && !first.getSourceId().isBlank()
                && sourceProviders.contains(first.getCatalog().getConnectorProvider().toLowerCase(Locale.ROOT))
                && request.getSplitsList().stream().allMatch(split -> split.hasCatalog()
                        && split.getCatalog().equals(first.getCatalog())
                        && split.getSourceId().equals(first.getSourceId())
                        && split.getOpaqueLocation().startsWith("s3://")
                        && !split.getCatalog().equals(out.getStorageAuthority().getCatalog()));
    }
}
