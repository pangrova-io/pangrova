package org.pangrova.shuffle.server;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.OriginalResultReadIntent;
import org.pangrova.protocol.meta.v1.ReadShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ShuffleCustodyOwner;
import org.pangrova.protocol.meta.v1.ShuffleProof;
import org.pangrova.protocol.meta.v1.ShuffleProofRequest;
import org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveLayoutHeader;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent;
import org.pangrova.protocol.shuffle.codec.ShuffleEvidencePages;
import org.pangrova.protocol.shuffle.codec.ShuffleIssuanceRoster;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.api.ShuffleCommitReceipt.ReadRange;
import org.pangrova.shuffle.security.enums.CapabilityOperation;
import org.pangrova.shuffle.server.ShuffleServiceModel.Allocation;
import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

import java.io.IOException;

/** Read-only projection of a recovery claim. A reservation alone cannot open or extend a stream. */
record ShuffleRecoveryAccess(long revision, long expires, ShuffleRecoveryEvidence evidence) {
    record ReadSelection(int partition, ReadRange range) {}

    static ShuffleRecoveryAccess load(MetaShuffleClient client, ShuffleCustodyOwner owner) {
        var selected = read(client, owner, ByteString.EMPTY);
        if (selected.getRevision() <= 0 || selected.getRootSha256().size() != 32
                || selected.getEventId().size() != 16 || selected.getRecoveryState() != 1) {
            throw new SecurityException("No retained Shuffle recovery evidence");
        }
        var raw = new ShuffleEvidencePages().read(selected.getRootSha256(), key -> {
            var value = read(client, owner, key);
            if (selected.getRevision() != value.getRevision() || !value.getEventId().equals(selected.getEventId())
                    || !value.getRootSha256().equals(selected.getRootSha256())
                    || !value.getAdmissionSha256().equals(selected.getAdmissionSha256())
                    || value.getRecoveryState() != 1) {
                throw new SecurityException("Shuffle recovery changed during observation");
            }
            return value.getPage();
        });
        try {
            var evidence = ShuffleRecoveryEvidence.parseFrom(raw);
            if (!evidence.getAdaptiveLayout().isEmpty()) {
                var id = selected.getEventId().asReadOnlyByteBuffer();
                var event = new java.util.UUID(id.getLong(), id.getLong());
                var layout = OriginalAdaptiveLayoutHeader.inspect(evidence.getAdaptiveLayout().toByteArray());
                if (!event.equals(layout.admission())) {
                    throw new SecurityException("Adaptive Shuffle layout belongs to another admission");
                }
            }
            var roster = ShuffleIssuanceRoster.encode(owner.getQueryId(), evidence);
            if (!selected.getRecoverable() || !selected.getRosterSha256().equals(ShuffleEvidencePages.digest(roster))
                    || !raw.equals(evidence.toByteString()) || evidence.getCheckpoint().isEmpty()
                    || evidence.getTasksCount() > 128 || !evidence.getUnknownFields().asMap().isEmpty()) {
                throw new SecurityException("Noncanonical Shuffle recovery evidence");
            }
            return new ShuffleRecoveryAccess(selected.getRevision(), MetaShuffleStore.millis(selected.getExpiresAt()),
                    evidence);
        } catch (IOException malformed) {
            throw new SecurityException("Cannot decode Shuffle recovery evidence", malformed);
        }
    }

    private static ShuffleProof read(MetaShuffleClient client, ShuffleCustodyOwner owner, ByteString key) {
        var request = ShuffleProofRequest.newBuilder().setOwner(owner).setPageSha256(key);
        return client.read(ReadShuffleCustodyRequest.newBuilder().setProof(request)).getProof();
    }

    long requireIssuedWriter(Allocation allocation, TaskAttemptId producer, long now) {
        long until = require(allocation, producer, CapabilityOperation.WRITE, now, Long.MAX_VALUE, false, null);
        try {
            requireIssued(producer, until);
            return until;
        } catch (IOException malformed) {
            throw new SecurityException("Invalid recovered Shuffle writer", malformed);
        }
    }

    long require(Allocation allocation, TaskAttemptId attempt, CapabilityOperation operation,
            long now, long requestedUntil, boolean issued, ReadSelection selection) {
        if (!allocation.identity().queryId().equals(attempt.getQueryOrJobId())) {
            throw new SecurityException("Foreign Shuffle recovery execution");
        }
        try {
            var layout = evidence.getAdaptiveLayout().isEmpty() ? null
                    : OriginalAdaptiveLayoutHeader.inspect(evidence.getAdaptiveLayout().toByteArray());
            long deadline = layout != null && layout.computeStage() == attempt.getStageId()
                    ? adaptive(allocation, attempt, operation, layout, selection)
                    : result(allocation, attempt, operation, selection, layout);
            long limit = Math.min(allocation.cleanupExpiresAtMs(), allocation.capabilityExpiresAtMs());
            if (deadline <= now || deadline > Math.min(Math.min(requestedUntil, expires), limit)
                    || issued && deadline != requestedUntil) {
                throw new SecurityException("Shuffle recovery deadline differs from reservation");
            }
            if (issued) requireIssued(attempt, deadline);
            return deadline;
        } catch (IOException malformed) {
            throw new SecurityException("Invalid Shuffle recovery intent", malformed);
        }
    }

    private long result(Allocation allocation, TaskAttemptId attempt, CapabilityOperation operation,
            ReadSelection selection, OriginalAdaptiveLayoutHeader layout) throws IOException {
        int partition = attempt.getPartitionId();
        if (operation != CapabilityOperation.READ || allocation.state() != ShuffleAllocationState.FINALIZED
                || allocation.owner().getFencingToken() > attempt.getExecutionOwner().getFencingToken()
                || partition < 0 || partition >= allocation.shape().partitionCount()
                || evidence.getResultIntent().isEmpty()) {
            throw new SecurityException("Recovered read has no retained finalized original allocation");
        }
        if (allocation.owner().getFencingToken() == attempt.getExecutionOwner().getFencingToken()
                && (!allocation.owner().equals(attempt.getExecutionOwner()) || !published(allocation))) {
            throw new SecurityException("Missing exact publication after Shuffle ownership transfer");
        }
        if (layout != null) {
            requireGather(allocation, attempt, layout);
        }
        if (selection != null && (selection.partition() != partition || selection.range() != null)) {
            throw new SecurityException("Recovered task may only reopen its original whole partition");
        }
        var intent = OriginalResultReadIntent.decode(evidence.getResultIntent().toByteArray());
        if (partition >= intent.partitions().size()) {
            throw new SecurityException("Missing original partition");
        }
        long deadline = intent.partitions().get(partition).deadlineEpochMs();
        if (!intent.covers(attempt, allocation.identity().shuffleId(), deadline)) {
            throw new SecurityException("Result attempt differs from the original read intent");
        }
        return deadline;
    }

    private boolean published(Allocation allocation) throws IOException {
        var id = allocation.identity();
        boolean seen = false;
        for (var fact : evidence.getAllocationsList()) {
            if (fact.getStage() != id.stageId() || fact.getEpoch() != id.planEpoch()) continue;
            if (seen || fact.getPublication().isEmpty() || fact.getRegistration().isEmpty()) return false;
            var registration = org.pangrova.common.json.CanonicalJsonMapper.readValue(
                    fact.getRegistration().toByteArray(), com.fasterxml.jackson.databind.JsonNode.class);
            var binding = registration.path("publication");
            if (!binding.path("queryId").asText("").equals(id.queryId())
                    || !binding.path("allocationId").asText("").equals(id.shuffleId())
                    || !binding.path("stageId").isIntegralNumber() || !binding.path("stageId").canConvertToInt()
                    || binding.path("stageId").intValue() != id.stageId()
                    || !binding.path("generation").isIntegralNumber() || !binding.path("generation").canConvertToLong()
                    || binding.path("generation").longValue() != id.planEpoch()) return false;
            seen = true;
        }
        return seen;
    }

    private void requireGather(Allocation allocation, TaskAttemptId attempt, OriginalAdaptiveLayoutHeader layout)
            throws IOException {
        if (evidence.getAdaptiveIntent().isEmpty() || layout.terminalStage() != attempt.getStageId()
                || allocation.identity().stageId() != layout.computeStage()
                || allocation.shape().partitionCount() != 1) {
            throw new SecurityException("Unexpected adaptive result stage");
        }
        var intent = OriginalAdaptiveShuffleIntent.decode(evidence.getAdaptiveIntent().toByteArray());
        if (intent.stageId() != layout.computeStage() || intent.generation() != allocation.identity().planEpoch()
                || !intent.outputAllocation().equals(allocation.identity().shuffleId())
                || !intent.queryId().equals(attempt.getQueryOrJobId())) {
            throw new SecurityException("Unexpected adaptive result allocation");
        }
    }

    private long adaptive(Allocation allocation, TaskAttemptId attempt, CapabilityOperation operation,
            OriginalAdaptiveLayoutHeader layout, ReadSelection selection) throws IOException {
        if (!allocation.owner().equals(attempt.getExecutionOwner()) || evidence.getAdaptiveIntent().isEmpty()) {
            throw new SecurityException("Missing original adaptive intent");
        }
        var intent = OriginalAdaptiveShuffleIntent.decode(evidence.getAdaptiveIntent().toByteArray());
        String id = allocation.identity().shuffleId();
        boolean writing = operation == CapabilityOperation.WRITE;
        if (writing) {
            ShuffleAccessControl.requireProducerAttempt(allocation, attempt, -1);
            if (allocation.state() != ShuffleAllocationState.REGISTERED
                    || allocation.identity().stageId() != layout.computeStage()
                    || allocation.identity().planEpoch() != intent.generation()) {
                throw new SecurityException("Wrong adaptive output generation");
            }
        } else if (operation != CapabilityOperation.READ || allocation.state() != ShuffleAllocationState.FINALIZED
                || layout.inputs().stream().noneMatch(input -> id.equals(input.allocation())
                        && input.producerStage() == allocation.identity().stageId()
                        && input.generation() == allocation.identity().planEpoch())) {
            throw new SecurityException("Wrong original adaptive input");
        }
        int partition = attempt.getPartitionId();
        if (partition < 0 || partition >= intent.partitions().size()) {
            throw new SecurityException("Missing original adaptive partition");
        }
        long deadline = intent.partitions().get(partition).deadlineEpochMs();
        if (!intent.covers(attempt, id, deadline, writing) || selection != null
                && !withinRecordedRange(evidence.getAdaptiveLayout().toByteArray(), layout, id, partition, selection)) {
            throw new SecurityException("Adaptive task differs from the original intent");
        }
        return deadline;
    }

    private void requireIssued(TaskAttemptId attempt, long deadline) throws IOException {
        boolean found = false;
        for (var task : evidence.getTasksList()) {
            var seal = TaskAdmissionSealRequest.parseFrom(task.getAdmissionSeal());
            if (!seal.getAttempt().getTaskId().equals(attempt.getTaskId())) continue;
            CanonicalTaskAdmissionSeals.validate(seal, attempt.getTaskId());
            if (found || !task.getExitReceipt().isEmpty() || !seal.getAttempt().equals(attempt)
                    || !seal.toByteString().equals(task.getAdmissionSeal())
                    || seal.getDeadlineEpochMs() != deadline) {
                throw new SecurityException("Shuffle read differs from the exact issued Worker task");
            }
            found = true;
        }
        if (!found) throw new SecurityException("Recovered task has not been durably issued");
    }

    private static boolean withinRecordedRange(byte[] layoutBytes, OriginalAdaptiveLayoutHeader layout,
            String allocation, int consumer, ReadSelection selection) throws IOException {
        var exchange = layout.inputs().stream().filter(input -> input.allocation().equals(allocation))
                .map(OriginalAdaptiveLayoutHeader.OriginalInput::exchange).findFirst().orElseThrow();
        var saved = org.pangrova.common.json.CanonicalJsonMapper.readValue(
                layoutBytes, com.fasterxml.jackson.databind.JsonNode.class);
        var task = saved.path("consumers").get(consumer);
        var group = task.path("partitions");
        int start = group.path("startInclusive").asInt(-1);
        int end = group.path("endExclusive").asInt(-1);
        if (selection.partition() < start || selection.partition() >= end || start < 0) {
            return false;
        }
        var ranges = task.path("ranges");
        if (!ranges.isArray()) {
            return false;
        }
        for (var input : ranges) {
            if (exchange.equals(input.path("exchange").asText())) {
                var expected = org.pangrova.common.json.CanonicalJsonMapper.readValue(
                        org.pangrova.common.json.CanonicalJsonMapper.writeValueAsBytes(input.path("range")),
                        org.pangrova.shuffle.api.ShuffleCommitReceipt.ReadRange.class);
                return expected.equals(selection.range());
            }
        }
        return selection.range() == null;
    }

}
