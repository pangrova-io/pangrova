package org.pangrova.generation.codec.execution;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.DataSplit;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** One source/snapshot contract for durable relational page admission and Worker dispatch. */
@Internal
public final class GenerationSourceAllocation {
    private final Map<String, String> sources;

    private GenerationSourceAllocation(Map<String, String> sources) {
        this.sources = Map.copyOf(sources);
    }

    public boolean isVector() {
        return sources.size() > 1;
    }

    /** Stage declarations retain an empty input, even when that source produced no splits. */
    public void requireVectorCoverage(GenerationStageGraph graph) {
        if (!isVector()) return;
        var declared = graph.stages().stream().flatMap(stage -> stage.sourceKeys().stream())
                .collect(Collectors.toSet());
        if (!sources.keySet().equals(declared)) {
            throw new IllegalArgumentException("Relational stage scans differ from the frozen tabular source vector");
        }
    }

    /** Requires every exact persisted source allocation to match the executable storage contract. */
    public List<DataSplit> decode(List<GenerationSplit> stored, List<String> stageSourceKeys,
            boolean requireLocalScan) {
        Set<String> stageSources = Set.copyOf(stageSourceKeys);
        if (isVector() && !sources.keySet().containsAll(stageSources)) {
            throw new IllegalArgumentException("Ordered tabular stage differs from its committed source vector");
        }
        var result = new ArrayList<DataSplit>(stored.size());
        var splitIds = new HashSet<String>();
        var sourceObjects = new HashSet<SourceObject>();
        for (GenerationSplit durable : stored) {
            try {
                DataSplit split = DataSplit.parseFrom(durable.canonicalSplitBytes());
                validateSplitIdentity(stageSources, durable, split, requireLocalScan);
                DataSplitProtoCodec.fileDetail(split);
                // The same object may appear under independent logical source identities.
                // Within one source, an object still has exactly one allocated scan.
                if (!sourceObjects.add(new SourceObject(split.getSourceId(), split.getDataObjectId()))) {
                    throw new IllegalArgumentException("Duplicate durable source-object allocation");
                }
                if (!splitIds.add(split.getSplitId())) {
                    throw new IllegalArgumentException("Duplicate durable canonical split identity");
                }
                result.add(split);
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalArgumentException(
                        "durable canonical split is malformed", e);
            }
        }
        return List.copyOf(result);
    }

    /** Resolves the immutable source snapshots recorded for this generation job. */
    public static GenerationSourceAllocation of(GenerationJob job) {
        if (job.artifactType().equals(org.pangrova.generation.api.constants.GenerationOutputTypeIds.TABULAR_EXPORT)
                && job.executionKind() == org.pangrova.generation.api.enums.GenerationExecutionKind.EXPORT) {
            var inputs = job.dependencySet().tabularInputs();
            if (inputs.isPresent()) return new GenerationSourceAllocation(inputs.orElseThrow().snapshots());
        }
        return new GenerationSourceAllocation(Map.of(job.sourceId(), job.sourceSnapshot()));
    }

    private record SourceObject(String sourceId, String objectId) {}

    private void validateSplitIdentity(Set<String> stageSources, GenerationSplit durable, DataSplit split,
            boolean requireLocalScan) {
        if (!split.getUnknownFields().asMap().isEmpty()
                || split.getSplitId().isBlank()
                || split.getConnectorId().isBlank()
                || !split.getSourceSnapshot().equals(sources.get(split.getSourceId()))
                || ((isVector() || requireLocalScan) && !stageSources.contains(split.getSourceId()))
                || split.getOpaqueLocation().isBlank()
                || !split.getDataObjectId().equals(durable.dataObjectId())) {
            throw new IllegalArgumentException(
                    "durable canonical split identity is incomplete or mismatched");
        }
    }

}
