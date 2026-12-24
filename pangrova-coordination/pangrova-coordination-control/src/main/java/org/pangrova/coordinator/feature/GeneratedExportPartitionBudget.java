package org.pangrova.coordinator.feature;

import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate.PublicationRead;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.OperatorBinding;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

/** Admission-only per-page bounds from the original complete publication pair scan and frozen task allocation. */
final class GeneratedExportPartitionBudget {
    private final Map<String, SourceSlot> partitions = new HashMap<>();
    private final Map<PublicationRead, Observation> observations = new HashMap<>();
    private final long[] cacheBytes;
    private final long[] remoteBytes;
    private Observation active;

    GeneratedExportPartitionBudget(List<List<GenerationSplit>> pages) {
        if (pages.isEmpty()) throw invalid();
        cacheBytes = new long[pages.size()];
        remoteBytes = new long[pages.size()];
        for (int partition = 0; partition < pages.size(); partition++) {
            if (pages.get(partition).isEmpty()) throw invalid();
            for (var split : pages.get(partition)) {
                if (partitions.putIfAbsent(split.dataObjectId(), new SourceSlot(partition)) != null) throw invalid();
            }
        }
    }

    /** The same immutable generated pointer may appear at multiple original read sites; charge it only once. */
    BiConsumer<String, Long> observe(ArtifactBinding artifact) {
        if (active != null && active.count != partitions.size()) throw invalid();
        var pointer = PublishedGenerationBindingResolver.publicationRead(artifact);
        var observation = new Observation(artifact.hasOriginalGeneratedValuesStorage());
        var previous = observations.putIfAbsent(pointer, observation);
        if (previous != null) {
            if (observation.remote != previous.remote || previous.count != partitions.size()) throw invalid();
            return (source, size) -> {};
        }
        active = observation;
        return (source, size) -> {
            var slot = partitions.get(source);
            if (active != observation || slot == null || slot.last == observation || size <= 0
                    || ++observation.count > partitions.size()) throw invalid();
            slot.last = observation;
            int partition = slot.partition;
            cacheBytes[partition] = Math.addExact(cacheBytes[partition], size);
            observation.bytes = Math.addExact(observation.bytes, size);
            if (observation.remote) remoteBytes[partition] = Math.addExact(remoteBytes[partition], size);
        };
    }

    Maxima finish(List<OperatorBinding> bindings) {
        var declared = new HashMap<PublicationRead, Long>();
        for (var binding : bindings) {
            for (var artifact : binding.getArtifactsList()) {
                var pointer = PublishedGenerationBindingResolver.publicationRead(artifact);
                long total = binding.getResources().getObjectStoreReadBytes();
                Long previous = declared.putIfAbsent(pointer, total);
                if (previous != null && previous.longValue() != total) throw invalid();
                var observed = observations.get(pointer);
                if (observed == null || observed.remote != artifact.hasOriginalGeneratedValuesStorage()
                        || observed.count != partitions.size() || observed.bytes != total || total <= 0) {
                    throw invalid();
                }
            }
        }
        if (!declared.keySet().equals(observations.keySet()) || declared.isEmpty()) throw invalid();
        long maximum = 0;
        long maximumRemote = 0;
        long total = 0;
        long totalRemote = 0;
        for (int i = 0; i < cacheBytes.length; i++) {
            if (cacheBytes[i] <= 0) throw invalid();
            maximum = Math.max(maximum, cacheBytes[i]);
            maximumRemote = Math.max(maximumRemote, remoteBytes[i]);
            total = Math.addExact(total, cacheBytes[i]);
            totalRemote = Math.addExact(totalRemote, remoteBytes[i]);
        }
        long declaredTotal = declared.values().stream().mapToLong(Long::longValue).reduce(0, Math::addExact);
        if (total != declaredTotal) throw invalid();
        return new Maxima(maximum, maximumRemote, total, totalRemote);
    }

    record Maxima(long maximumCacheBytes, long maximumRemoteBytes, long totalCacheBytes, long totalRemoteBytes) {}

    private static final class SourceSlot {
        final int partition;
        Observation last;

        SourceSlot(int partition) { this.partition = partition; }
    }

    private static final class Observation {
        final boolean remote;
        int count;
        long bytes;

        Observation(boolean remote) { this.remote = remote; }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException(
                "Generated export bounds differ from the original publication and task allocation");
    }
}
