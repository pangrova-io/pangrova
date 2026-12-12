package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SourceHoldStatus;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.DataSplit;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Frozen relational allocation of the original retained input cohort, metadata only. */
final class RetainedMaterializationInputPlan {
    // Independent from connector I/O grant: bound the retained canonical split bytes before scheduling.
    private static final long MAX_PLAN_BYTES = 64L * 1024 * 1024;

    private final Map<String, SourceInputs> inputs = new LinkedHashMap<>();
    private final AuthorizedRelation relation;
    private long encodedBytes;

    RetainedMaterializationInputPlan(List<SourceHoldStatus> members, AuthorizedRelation relation) {
        this.relation = relation;
        members.forEach(member -> inputs.put(member.hold().source().id(), new SourceInputs(member.hold())));
        if (inputs.size() != members.size()
                || !inputs.keySet().equals(relation.sourceSchemaNames())) {
            throw new IllegalArgumentException("Retained materialization input vector differs from compilation");
        }
    }

    void accept(DataSplit split) {
        var input = inputs.get(split.getSourceId());
        if (input == null) throw new IllegalArgumentException("Materialization includes an unretained source");
        // This is the already certified publication scope, not the coverage/candidate-only identity.
        // Restrict exact receipts to the existing whole-object S3 locator domain, without granting a task kind.
        if (split.hasExactSourceRevision()) {
            var receipt = ExactSourceReadContract.require(split);
            ExactSourceReadContract.PhysicalLocatorPublication.forSelectedSource(
                    input.hold().source().format(), input.hold().source().location(),
                    receipt.scopeSha256()).requireReceipt(split);
        }
        // Store at most the durable Base64 bytes plus the digest and object identity, before allocating them.
        long bytes = 4L * ((split.getSerializedSize() + 2L) / 3)
                + 64 + split.getDataObjectId().length() * 4L;
        encodedBytes = Math.addExact(encodedBytes, bytes);
        if (encodedBytes > MAX_PLAN_BYTES) {
            throw new IllegalStateException("Retained materialization inputs exceed the bounded plan metadata budget");
        }
        input.splits().add(SnapshotGenerationSplitPlanner.canonicalGenerationSplit(
                split, input.hold().source().snapshot(), input.objects()));
    }

    Summary finish() {
        var splits = new LinkedHashMap<String, List<GenerationSplit>>();
        var counts = new LinkedHashMap<String, Integer>();
        inputs.forEach((id, input) -> {
            splits.put(id, List.copyOf(input.splits()));
            counts.put(id, input.splits().size());
        });
        var allocation = FeatureExportStageGraph.fixedAllocation(relation.stageGraph(), splits);
        int partitions = relation.stageGraph().stages().stream()
                .mapToInt(stage -> allocation.pages(stage.stageId()).size()).reduce(0, Math::addExact);
        return new Summary(relation.stageGraph().sha256(), allocation.sha256(), Map.copyOf(counts), partitions);
    }

    record Summary(String stageGraphSha256, String allocationSha256,
            Map<String, Integer> sourceSplitCounts, int partitionCount) {}

    private record SourceInputs(DatasetSourceHold hold, Set<String> objects, List<GenerationSplit> splits) {
        SourceInputs(DatasetSourceHold hold) {
            this(hold, new HashSet<>(), new ArrayList<>());
        }
    }
}
