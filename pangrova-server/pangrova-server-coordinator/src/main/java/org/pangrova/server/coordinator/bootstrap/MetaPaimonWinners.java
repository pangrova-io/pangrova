package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.OriginalSdkWriteIssuance;
import org.pangrova.protocol.catalog.PaimonAppendWinner;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** Only elected original completions enter. A retry cannot replace a partition or fill an omitted journal slot. */
final class MetaPaimonWinners {
    private record Partition(int stage, int partition) {}
    private record Elected(Partition partition, PaimonAppendWinner evidence, boolean exclusive) {}
    private record Issuance(Partition partition, String task) {}
    private final Map<String, Issuance> issued = new HashMap<>();
    private final java.util.Set<Partition> planned = new HashSet<>();
    private final Map<String, Elected> byTask = new HashMap<>();
    private final Map<Partition, String> byPartition = new HashMap<>();
    private boolean frozen;

    private com.google.protobuf.ByteString originalPlan;
    private List<com.google.protobuf.ByteString> originalPieces = List.of();

    synchronized void bindOriginal(com.google.protobuf.ByteString original,List<com.google.protobuf.ByteString> pieces) {
        if (!issued.isEmpty() || frozen) throw denied();
        var digest = org.pangrova.protocol.checksum.ProtocolChecksums.sha256(original).getDigest();
        var list=pieces.stream().map(p -> org.pangrova.protocol.checksum.ProtocolChecksums.sha256(p).getDigest()).toList();
        if (originalPlan!=null && (!originalPlan.equals(digest)||!originalPieces.equals(list)))throw denied();
        originalPlan=digest;
        originalPieces=list;
    }

    /** Called only by the live pre-transport plan. Later receipt validation never creates an issued slot. */
    synchronized OriginalSdkWriteAdmission.PaimonAppend issue(TaskRequest task, OriginalSdkWriteAdmission.PaimonAppend selected) {
        var attempt = task.getAttempt();
        if(!originalPieces.isEmpty() && (selected.allocation().requiresExclusiveWriter() || attempt.getStageId()!=0
                || attempt.getPartitionId()<0 || attempt.getPartitionId()>=originalPieces.size()
                || !task.getSubstraitPlanChecksum().getDigest().equals(originalPieces.get(attempt.getPartitionId()))))throw denied();
        var key = new Partition(attempt.getStageId(), attempt.getPartitionId());
        var slot = new Issuance(key, attempt.getTaskId());
        var hash = selected.allocation().allocationSha256();
        var previous = issued.get(hash);
        if (previous != null) {
            if (!previous.equals(slot)) throw denied();
            return selected;
        }
        if (frozen || issued.size() >= 128 || !planned.contains(key) && planned.size() >= PaimonAppendWinner.MAX_ELECTED) {
            throw denied();
        }
        issued.put(hash, slot);
        planned.add(key);
        return selected;
    }

    synchronized void elect(TaskRequest task, OriginalSdkWriteAdmission.PaimonAppend admitted, byte[] bytes) {
        var issued = admitted.allocation();
        var attempt = task.getAttempt();
        var key = new Partition(attempt.getStageId(), attempt.getPartitionId());
        var evidence = PaimonAppendWinner.elected(admitted, bytes);
        if (!new Issuance(key, attempt.getTaskId()).equals(this.issued.get(issued.allocationSha256()))
                || !issued.taskId().equals(attempt.getTaskId()) || !issued.executionId().equals(attempt.getQueryOrJobId())) {
            throw denied();
        }
        var prior = byTask.get(issued.taskId());
        if (prior != null) {
            if (!prior.partition().equals(key)) throw denied();
            prior.evidence().requireSame(evidence);
            return;
        }
        if (frozen || byTask.size() >= PaimonAppendWinner.MAX_ELECTED || byPartition.containsKey(key)
                || !byTask.isEmpty() && (issued.requiresExclusiveWriter() || byTask.values().stream().anyMatch(Elected::exclusive))) {
            throw denied();
        }
        byTask.put(issued.taskId(), new Elected(key, evidence, issued.requiresExclusiveWriter()));
        byPartition.put(key, issued.taskId());
    }

    synchronized List<OriginalSdkWriteIssuance> requireJournal(WriteCommitEntry entry,
            PaimonStagedObject.Plan plan, String seed,
            java.util.Optional<org.pangrova.protocol.catalog.PaimonMutationActions> mutation) {
        var fragments = entry.fragments();
        if (!originalPieces.isEmpty() && originalPieces.size()!=planned.size() || fragments.isEmpty() || fragments.size() != byTask.size() || !planned.equals(byPartition.keySet())) throw denied();
        if (mutation.isPresent() && (fragments.size() != 1 || byTask.size()!=1 || !originalPieces.isEmpty()
                || !byTask.values().iterator().next().exclusive()
                || !mutation.orElseThrow().statementMode().equals(entry.writeMode()))) throw denied();
        var handle = OriginalSdkWriteIssuance.originalOutputHandleSha256(entry.writeOutputBinding());
        var tasks = new HashSet<String>();
        var result = new ArrayList<OriginalSdkWriteIssuance>(fragments.size());
        for (var fragment : fragments) {
            var issued = mutation.isPresent()
                    ? PaimonAppendWinner.restoreMutation(plan, handle, seed, mutation.orElseThrow(), fragment)
                    : PaimonAppendWinner.restore(plan, handle, seed, fragment);
            var selected = byTask.get(issued.taskId());
            if (selected == null || !tasks.add(issued.taskId()) || !entry.queryId().equals(issued.executionId())
                    || !issued.matchesOriginalOwner(entry.ownerId(), entry.ownerIncarnation(), entry.executionFencingToken())) {
                throw denied();
            }
            selected.evidence().requireRestored(issued, seed, fragment);
            result.add(issued);
        }
        frozen = true;
        return List.copyOf(result);
    }

    private static SecurityException denied() {
        return new SecurityException("Paimon INSERT differs from its complete original elected Worker cohort");
    }
}
