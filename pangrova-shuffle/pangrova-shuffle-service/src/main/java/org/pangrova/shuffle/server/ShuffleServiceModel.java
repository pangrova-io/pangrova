package org.pangrova.shuffle.server;

import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

import java.security.MessageDigest;
import java.util.List;
import java.util.UUID;

import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;

/** Internal immutable state exchanged between the service and durable metadata stores. */
final class ShuffleServiceModel {

    private ShuffleServiceModel() {}

    record AllocationIdentity(
            String shuffleId,
            String queryId,
            int stageId,
            long planEpoch) {}

    record AllocationShape(
            int partitionCount,
            int expectedProducerCount,
            byte[] producerSetChecksum) {
        AllocationShape {
            producerSetChecksum = producerSetChecksum.clone();
        }

        @Override
        public byte[] producerSetChecksum() {
            return producerSetChecksum.clone();
        }
    }

    record Allocation(
            AllocationIdentity identity,
            ExecutionOwnerIdentity owner,
            AllocationShape shape,
            long capabilityExpiresAtMs,
            long cleanupExpiresAtMs,
            long metadataVersion,
            ShuffleAllocationState state) {}

    record RegisterCommand(
            String requestedShuffleId,
            String queryId,
            int stageId,
            long planEpoch,
            ExecutionOwnerIdentity owner,
            AllocationShape shape,
            long capabilityExpiresAtMs) {}

    record BatchIdentity(
            String shuffleId,
            int producerPartitionId,
            int producerAttemptId,
            int outputPartitionId,
            long batchSequence) {
        String objectKey() {
            return producerPrefix(shuffleId, producerPartitionId, producerAttemptId)
                    + "output-" + outputPartitionId + "/batch-" + batchSequence + ".bin";
        }

        static String producerPrefix(String shuffleId, int producerPartitionId, int producerAttemptId) {
            return shuffleId + "/producer-" + producerPartitionId + "/attempt-" + producerAttemptId + "/";
        }
    }

    record StoredBatch(
            BatchIdentity identity,
            TaskAttemptId producerAttempt,
            String objectKey,
            long sizeBytes,
            long rowCount,
            byte[] checksum) {
        StoredBatch {
            checksum = checksum.clone();
        }

        @Override
        public byte[] checksum() {
            return checksum.clone();
        }
    }

    record ReadBatch(long outputSequence, String objectKey, long sizeBytes, long rowCount, byte[] checksum) {
        ReadBatch {
            checksum = checksum.clone();
        }

        @Override
        public byte[] checksum() {
            return checksum.clone();
        }
    }

    record PublishedPartition(
            long planEpoch, int committedProducerCount, byte[] producerSetChecksum, PartitionPublication publication) {
        PublishedPartition {
            producerSetChecksum = producerSetChecksum.clone();
        }

        @Override
        public byte[] producerSetChecksum() {
            return producerSetChecksum.clone();
        }

        FinalizedPartition partition() {
            return publication.partition();
        }
    }

    record PartitionExpectation(
            int partitionId,
            long expectedLastSequence,
            long totalBytes,
            long totalBatches,
            long totalRows,
            byte[] checksum) {
        PartitionExpectation {
            checksum = checksum.clone();
        }

        @Override
        public byte[] checksum() {
            return checksum.clone();
        }
    }

    record CommitCommand(
            String shuffleId,
            TaskAttemptId attempt,
            List<PartitionExpectation> partitions) {
        CommitCommand {
            partitions = List.copyOf(partitions);
        }
    }

    record CommitResult(int acceptedPartitions, long totalBytes, long fencingToken) {}

    record FinalizedPartition(
            int partitionId,
            long totalBytes,
            long totalRows,
            long committedLastSequence,
            byte[] checksum,
            List<org.pangrova.shuffle.api.ShuffleCommitReceipt.ReadRange> readRanges) {
        FinalizedPartition(int partitionId, long totalBytes, long totalRows, long committedLastSequence,
                byte[] checksum) {
            this(partitionId, totalBytes, totalRows, committedLastSequence, checksum, List.of());
        }

        FinalizedPartition {
            checksum = checksum.clone();
            readRanges = List.copyOf(readRanges);
            org.pangrova.shuffle.api.ShuffleCommitReceipt.requireRangeCoverage(
                    committedLastSequence, totalBytes, totalRows, readRanges);
        }

        @Override
        public byte[] checksum() {
            return checksum.clone();
        }
    }

    record PartitionPublication(
            FinalizedPartition partition,
            byte[] manifestRoot,
            List<UUID> nodeIds,
            long rangeTargetBytes) {
        PartitionPublication(FinalizedPartition partition, byte[] manifestRoot) {
            this(partition, manifestRoot, List.of(), ShuffleReadRanges.TARGET_BYTES);
        }

        PartitionPublication {
            if (rangeTargetBytes <= 0) throw new IllegalArgumentException("Invalid shuffle range target");
            long total = Math.addExact(partition.committedLastSequence(), 1);
            if (total < 0 || manifestRoot.length != ShufflePartitionManifest.rootSize(total)) {
                throw new IllegalArgumentException("manifest root does not match finalized partition");
            }
            manifestRoot = manifestRoot.clone();
            nodeIds = List.copyOf(nodeIds);
        }

        @Override
        public byte[] manifestRoot() {
            return manifestRoot.clone();
        }
    }

    record FinalizeFence(
            long planEpoch,
            ExecutionOwnerIdentity owner,
            int expectedProducerCount,
            byte[] producerSetChecksum,
            long metadataVersion) {
        FinalizeFence {
            producerSetChecksum = producerSetChecksum.clone();
        }

        @Override
        public byte[] producerSetChecksum() {
            return producerSetChecksum.clone();
        }

        void requireBinding(Allocation allocation) {
            if (!allocation.owner().equals(owner)
                    || allocation.identity().planEpoch() != planEpoch
                    || allocation.shape().expectedProducerCount() != expectedProducerCount
                    || !MessageDigest.isEqual(allocation.shape().producerSetChecksum(), producerSetChecksum)) {
                throw new SecurityException("shuffle finalization fence does not match allocation");
            }
        }
    }

    /** A successor may observe immutable original publication, not allocate, finalize, or acquire a read grant. */
    record FinalizedObservation(AllocationIdentity original, AllocationShape shape,
            ExecutionOwnerIdentity issuedOwner, ExecutionOwnerIdentity observingOwner) {
        FinalizedObservation {
            java.util.Objects.requireNonNull(original);
            java.util.Objects.requireNonNull(shape);
            java.util.Objects.requireNonNull(issuedOwner);
            java.util.Objects.requireNonNull(observingOwner);
            if (original.shuffleId().isBlank() || original.queryId().isBlank() || original.stageId() < 0
                    || original.planEpoch() <= 0 || shape.partitionCount() <= 0 || shape.expectedProducerCount() <= 0
                    || shape.producerSetChecksum().length != 32 || issuedOwner.getFencingToken() <= 0
                    || observingOwner.getFencingToken() <= issuedOwner.getFencingToken()) {
                throw new IllegalArgumentException("Finalized observation needs an exact original successor scope");
            }
        }

        void requireOriginal(Allocation active) {
            if (!active.identity().equals(original) || !active.owner().equals(issuedOwner)
                    || active.shape().partitionCount() != shape.partitionCount()
                    || active.shape().expectedProducerCount() != shape.expectedProducerCount()
                    || !MessageDigest.isEqual(active.shape().producerSetChecksum(), shape.producerSetChecksum())) {
                throw new IllegalArgumentException("Stored Shuffle allocation differs from the original publication");
            }
            if (active.state() != ShuffleAllocationState.FINALIZED) {
                throw new IllegalStateException("Original Shuffle allocation is not finalized");
            }
        }
    }

    record FinalizeCommand(
            String shuffleId,
            FinalizeFence fence,
            List<PartitionPublication> partitions) {
        FinalizeCommand {
            partitions = List.copyOf(partitions);
        }
    }

    record FinalizeResult(
            int committedProducerCount,
            byte[] producerSetChecksum,
            List<FinalizedPartition> partitions,
            long totalBytes,
            long totalRows) {
        FinalizeResult {
            producerSetChecksum = producerSetChecksum.clone();
            partitions = List.copyOf(partitions);
        }

        @Override
        public byte[] producerSetChecksum() {
            return producerSetChecksum.clone();
        }
    }

    record CleanupCommand(String queryId, ExecutionOwnerIdentity owner) {}

    record CleanupLease(String owner, long nowMs, long expiresAtMs) {
        CleanupLease {
            if (owner == null || owner.isBlank() || nowMs <= 0 || expiresAtMs <= nowMs) {
                throw new IllegalArgumentException("cleanup lease is invalid");
            }
        }
    }

    sealed interface CleanupStart permits CleanupPlan, CleanupReceipt {}

    record CleanupPlan(String queryId, String leaseOwner, boolean recoverWrites) implements CleanupStart {
        CleanupPlan {
            if (queryId == null || queryId.isBlank() || leaseOwner == null || leaseOwner.isBlank()) {
                throw new IllegalArgumentException("cleanup plan is invalid");
            }
        }
    }

    record CleanupReceipt(String queryId, long revocationGeneration, long convergedAtMs,
                          boolean uncertainWriteHandoff) implements CleanupStart {
        CleanupReceipt {
            if (queryId == null || queryId.isBlank() || revocationGeneration <= 0 || convergedAtMs <= 0) {
                throw new IllegalArgumentException("cleanup receipt is invalid");
            }
        }
    }
}
