package org.pangrova.shuffle.server;

import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.shuffle.codec.ShufflePartitionManifestChecksum;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.server.ShuffleServiceModel.Allocation;
import org.pangrova.shuffle.server.ShuffleServiceModel.BatchIdentity;
import org.pangrova.shuffle.server.ShuffleServiceModel.CommitCommand;
import org.pangrova.shuffle.server.ShuffleServiceModel.PartitionExpectation;
import org.pangrova.shuffle.server.ShuffleServiceModel.PartitionPublication;
import org.pangrova.shuffle.server.ShuffleServiceModel.StoredBatch;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Stream;

/** One private revision. Only the ledger can make its complete after-image visible. */
final class ShuffleBatchInventory {
    static final Comparator<BatchIdentity> ORDER = Comparator.comparingInt(BatchIdentity::outputPartitionId)
            .thenComparingInt(BatchIdentity::producerPartitionId).thenComparingLong(BatchIdentity::batchSequence);

    final String shuffle;
    final ShuffleSubmissions submissions;
    final Map<Long, Producer> attempts = new TreeMap<>();
    final Map<Integer, Producer> winners = new TreeMap<>();
    final Map<UUID, Window> windows = new TreeMap<>();
    final Map<Integer, List<UUID>> nodes = new TreeMap<>();
    final Map<Integer, Long> rangeTargets = new TreeMap<>();
    final Set<String> manifests = new TreeSet<>();

    ShuffleBatchInventory(String shuffle) {
        this(shuffle, UUID.randomUUID());
    }

    ShuffleBatchInventory(String shuffle, UUID allocation) {
        submissions = new ShuffleSubmissions(allocation);
        if (shuffle.isBlank()) throw new IllegalArgumentException("Missing shuffle identity");
        this.shuffle = shuffle;
    }

    record Window(String key, long admitUntil, long recoveryAfter) {
        Window {
            if (key.isBlank() || admitUntil <= 0 || recoveryAfter < admitUntil) throw new IllegalArgumentException("Invalid shuffle window");
        }
    }

    static final class Producer {
        final TaskAttemptId attempt;
        final Map<Integer, List<StoredBatch>> outputs = new TreeMap<>();

        Producer(TaskAttemptId attempt) {
            this.attempt = attempt;
        }

        private void validate(List<PartitionExpectation> partitions) {
            if (partitions.size() != outputs.size()) {
                throw new IllegalStateException("Missing shuffle partition coverage");
            }
            Set<Integer> seen = new HashSet<>();
            for (var expected : partitions) {
                var batches = outputs.get(expected.partitionId());
                if (batches == null || !seen.add(expected.partitionId())) {
                    throw new IllegalStateException("Unknown or duplicate shuffle partition");
                }
                var digest = ShufflePartitionManifestChecksum.accumulator();
                long bytes = 0;
                long rows = 0;
                for (var batch : batches) {
                    digest.add(batch.identity().batchSequence(), batch.sizeBytes(), batch.rowCount(), batch.checksum());
                    bytes = Math.addExact(bytes, batch.sizeBytes());
                    rows = Math.addExact(rows, batch.rowCount());
                }
                if (expected.totalBytes() != bytes || expected.totalRows() != rows
                        || expected.totalBatches() != batches.size()
                        || expected.expectedLastSequence() != batches.size() - 1L
                        || !MessageDigest.isEqual(digest.finishNonEmpty(), expected.checksum())) {
                    throw new IllegalStateException("Shuffle summary differs from accepted batches");
                }
            }
        }
    }

    static long key(TaskAttemptId attempt) {
        if (attempt.getAttemptId() < 0 || attempt.getPartitionId() < 0
                || !attempt.getUnknownFields().asMap().isEmpty()) {
            throw new SecurityException("Invalid shuffle attempt");
        }
        WorkerExecutionIdentity.from(attempt.getWorkerExecutionIdentity());
        return ((long) attempt.getPartitionId() << Integer.SIZE) | attempt.getAttemptId();
    }

    Producer requireAttempt(TaskAttemptId attempt) {
        var producer = attempts.computeIfAbsent(key(attempt), id -> new Producer(attempt));
        if (!producer.attempt.equals(attempt)) throw new SecurityException("Changed original shuffle attempt");
        return producer;
    }

    void accept(Allocation allocation, TaskAttemptId attempt, List<StoredBatch> page) {
        if (page.isEmpty() || page.size() > ShuffleWriteSession.MAX_BATCHES) {
            throw new IllegalArgumentException("Invalid shuffle window size");
        }
        var producer = requireAttempt(attempt);
        for (var batch : page) {
            var id = batch.identity();
            int output = id.outputPartitionId();
            ShuffleAccessControl.requireProducerAttempt(allocation, attempt, output);
            if (output < 0 || !shuffle.equals(id.shuffleId()) || !attempt.equals(batch.producerAttempt())
                    || id.producerPartitionId() != attempt.getPartitionId()
                    || id.producerAttemptId() != attempt.getAttemptId() || !id.objectKey().equals(batch.objectKey())
                    || id.batchSequence() < 0 || batch.sizeBytes() <= 0 || batch.rowCount() <= 0
                    || batch.checksum().length != 32) {
                throw new SecurityException("Invalid shuffle batch identity or extent");
            }
            var rows = producer.outputs.computeIfAbsent(output, ignored -> new ArrayList<>());
            if (id.batchSequence() < rows.size()) {
                var original = rows.get(Math.toIntExact(id.batchSequence()));
                if (original.sizeBytes() != batch.sizeBytes() || original.rowCount() != batch.rowCount()
                        || !MessageDigest.isEqual(original.checksum(), batch.checksum())) {
                    throw new IllegalStateException("Conflicting replay of shuffle batch");
                }
            } else {
                requireNewer(attempt);
                if (id.batchSequence() != rows.size()) throw new IllegalStateException("Noncontiguous shuffle batches");
                rows.add(batch);
            }
        }
    }

    private void requireNewer(TaskAttemptId next) {
        var prior = winners.get(next.getPartitionId());
        if (prior != null && (prior.attempt.getAttemptId() >= next.getAttemptId()
                || prior.attempt.getFencingToken() >= next.getFencingToken())) {
            throw new SecurityException("Producer attempt fenced by committed winner");
        }
    }

    boolean commit(CommitCommand command) {
        var attempt = command.attempt();
        var producer = requireAttempt(attempt);
        producer.validate(command.partitions());
        if (winners.get(attempt.getPartitionId()) == producer) return false;
        requireNewer(attempt);
        winners.put(attempt.getPartitionId(), producer);
        return true;
    }

    Stream<StoredBatch> committed() {
        return winners.values().stream().flatMap(producer -> producer.outputs.values().stream())
                .flatMap(List::stream).sorted(Comparator.comparing(StoredBatch::identity, ORDER));
    }

    /** Fold only elected attempts, in the same sequence as the object writer. */
    PartitionPublication partition(int output) {
        var ids = nodes.getOrDefault(output, List.of()).iterator();
        var writer = new ShufflePartitionManifest.Writer((digest, bytes) -> {
            if (!manifests.contains(ShufflePartitionManifest.objectKey(shuffle, digest))) {
                throw new IllegalStateException("Manifest node was never acknowledged");
            }
        }, rangeTargets.getOrDefault(output, ShuffleReadRanges.TARGET_BYTES), () -> {
            if (!ids.hasNext()) throw new IllegalStateException("Missing manifest node identity");
            return ids.next();
        });
        for (var producer : winners.values()) {
            producer.outputs.getOrDefault(output, List.of()).forEach(writer::add);
        }
        var result = writer.finish(output);
        if (ids.hasNext()) throw new IllegalStateException("Unexpected manifest node identity");
        return result;
    }

    void validate(Allocation allocation) {
        if (!shuffle.equals(allocation.identity().shuffleId())) throw new SecurityException("Foreign shuffle revision");
        int partitions = allocation.shape().partitionCount();
        if (rangeTargets.keySet().stream().anyMatch(output -> output >= partitions)
                || nodes.keySet().stream().anyMatch(output -> output >= partitions)) {
            throw new SecurityException("Foreign shuffle publication");
        }
        for (var producer : attempts.values()) {
            ShuffleAccessControl.requireProducerAttempt(allocation, producer.attempt, -1);
            for (int output : producer.outputs.keySet()) {
                ShuffleAccessControl.requireProducerAttempt(allocation, producer.attempt, output);
            }
        }
    }
}
