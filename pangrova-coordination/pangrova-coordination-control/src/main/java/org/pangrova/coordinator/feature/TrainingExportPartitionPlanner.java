package org.pangrova.coordinator.feature;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.StageSplitPartitions;
import org.pangrova.coordinator.query.execution.split.SplitPlacementWeight;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.v2.DataSplit;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** Deterministic scan-only work sizing. Byte-equivalent work is not a physical byte or output bound. */
final class TrainingExportPartitionPlanner {
    static final long TARGET_SCAN_WORK = 256L * 1024 * 1024;
    static final int TARGET_SPLITS_PER_PAGE = 64;
    static final int MAX_INDEPENDENT_PAGES = 4096;

    private TrainingExportPartitionPlanner() {}

    record Allocation(List<List<GenerationSplit>> pages, String sha256) {
        Allocation {
            pages = pages.stream().map(List::copyOf).toList();
        }
    }

    private record WeightedSplit(GenerationSplit split, long work) {}

    /** Only compiler-proven scan/filter/project single-stage queries may change their partition count. */
    static Optional<Allocation> plan(AuthorizedRelation compiled, List<GenerationSplit> splits) {
        var graph = compiled.stageGraph();
        if (!compiled.splitIndependent() || graph.stages().size() != 1 || !graph.transfers().isEmpty()) {
            return Optional.empty();
        }
        var stage = graph.stages().get(0);
        if (!"OUTPUT".equals(stage.taskType()) || stage.sources().size() != 1) {
            return Optional.empty();
        }
        return Optional.of(allocate(stage.parallelism(), splits));
    }

    static Allocation allocate(int originalParallelism, List<GenerationSplit> splits) {
        if (originalParallelism <= 0 || originalParallelism > MAX_INDEPENDENT_PAGES) {
            throw new IllegalArgumentException("Training Dataset independent scan exceeds its page planning budget");
        }
        var weighted = splits.stream().sorted(Comparator.comparing(GenerationSplit::dataObjectId)
                        .thenComparing(GenerationSplit::splitSha256))
                .map(split -> new WeightedSplit(split, scanWork(split))).toList();
        if (weighted.stream().map(value -> value.split().dataObjectId()).distinct().count() != weighted.size()) {
            throw new IllegalArgumentException("Training Dataset source object appears more than once");
        }
        long totalWork = weighted.stream().mapToLong(WeightedSplit::work).reduce(0, Math::addExact);
        long target = Math.max(ceil(totalWork, TARGET_SCAN_WORK), ceil(weighted.size(), TARGET_SPLITS_PER_PAGE));
        // A connector split cannot be subdivided without a separate physical range/row identity.
        long desired = Math.max(originalParallelism, Math.min(weighted.size(), target));
        if (desired > MAX_INDEPENDENT_PAGES) {
            throw new IllegalArgumentException("Training Dataset independent scan exceeds its bounded page cohort; "
                    + "reduce the source cohort or explicitly repartition the export");
        }
        var allocated = StageSplitPartitions.partitionSplits(weighted, Math.toIntExact(desired), WeightedSplit::work)
                .stream().map(page -> page.stream().map(WeightedSplit::split).toList()).toList();
        return new Allocation(allocated, digest(allocated));
    }

    private static long scanWork(GenerationSplit split) {
        try {
            var data = DataSplit.parseFrom(split.canonicalSplitBytes());
            if (data.getLength() < 0) {
                throw new IllegalArgumentException("Training Dataset split size is outside the signed byte budget");
            }
            // Typed manifest partitions may have no object byte range; their physical row
            // count is still useful work information. Share the query scheduler estimator
            // rather than inventing format policies or approximating them as one byte.
            return SplitPlacementWeight.forBoundSplit(data);
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Training Dataset source split lacks canonical scan bytes", invalid);
        }
    }

    private static long ceil(long value, long unit) {
        return value / unit + (value % unit == 0 ? 0 : 1);
    }

    private static String digest(List<List<GenerationSplit>> pages) {
        MessageDigest digest = Sha256Digests.sha256();
        digest.update("training-export-partition-allocation-v1".getBytes(StandardCharsets.UTF_8));
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(pages.size()).array());
        for (var page : pages) {
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(page.size()).array());
            for (var split : page) {
                digest.update(HexFormat.of().parseHex(split.splitSha256()));
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
