package org.pangrova.coordinator.feature;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.StageSplitPartitions;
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

/** Deterministic scan-only work sizing. Physical bytes are estimates, never a proof of bounded output. */
final class TrainingExportPartitionPlanner {
    static final long TARGET_SCAN_BYTES = 256L * 1024 * 1024;
    static final int TARGET_SPLITS_PER_PAGE = 64;
    static final int MAX_INDEPENDENT_PAGES = 4096;

    private TrainingExportPartitionPlanner() {}

    record Allocation(List<List<GenerationSplit>> pages, String sha256) {
        Allocation {
            pages = pages.stream().map(List::copyOf).toList();
        }
    }

    private record WeightedSplit(GenerationSplit split, long bytes) {}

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
                .map(split -> new WeightedSplit(split, physicalBytes(split))).toList();
        if (weighted.stream().map(value -> value.split().dataObjectId()).distinct().count() != weighted.size()) {
            throw new IllegalArgumentException("Training Dataset source object appears more than once");
        }
        long totalBytes = weighted.stream().mapToLong(WeightedSplit::bytes).reduce(0, Math::addExact);
        long target = Math.max(ceil(totalBytes, TARGET_SCAN_BYTES), ceil(weighted.size(), TARGET_SPLITS_PER_PAGE));
        // A connector split cannot be subdivided without a separate physical range/row identity.
        long desired = Math.max(originalParallelism, Math.min(weighted.size(), target));
        if (desired > MAX_INDEPENDENT_PAGES) {
            throw new IllegalArgumentException("Training Dataset independent scan exceeds its bounded page cohort; "
                    + "reduce the source cohort or explicitly repartition the export");
        }
        var allocated = StageSplitPartitions.partitionSplits(weighted, Math.toIntExact(desired), WeightedSplit::bytes)
                .stream().map(page -> page.stream().map(WeightedSplit::split).toList()).toList();
        return new Allocation(allocated, digest(allocated));
    }

    private static long physicalBytes(GenerationSplit split) {
        try {
            long size = DataSplit.parseFrom(split.canonicalSplitBytes()).getLength();
            if (size < 0) {
                throw new IllegalArgumentException("Training Dataset split size is outside the signed byte budget");
            }
            return Math.max(1, size);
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
