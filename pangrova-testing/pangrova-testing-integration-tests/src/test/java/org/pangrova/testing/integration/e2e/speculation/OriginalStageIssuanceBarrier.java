package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** One-shot observation of the packaged Coordinator before the original conditional publication. */
final class OriginalStageIssuanceBarrier implements AutoCloseable {
    private final Path armed;
    private final Path marker;
    private final String digest;
    private final boolean compute;
    private final String command;
    private boolean closed;

    OriginalStageIssuanceBarrier(Path directory, String digest, boolean compute) throws IOException {
        Sha256Digests.requireSha256(digest, "original key digest");
        this.digest = digest;
        this.compute = compute;
        var nonce = UUID.randomUUID();
        armed = directory.resolve("armed");
        marker = directory.resolve("paused-" + nonce);
        command = nonce + " " + digest + (compute ? " COMPUTE" : " RESULT");
        var pending = Files.createTempFile(directory, "command-", ".pending");
        try {
            Files.writeString(pending, command);
            Files.createLink(armed, pending);
        } finally {
            Files.deleteIfExists(pending);
        }
    }

    boolean paused() {
        return Files.isRegularFile(marker);
    }

    int verify(IndependentLocalProcesses processes, String id, ProcessMetaAuthority.Shuffle proof) throws IOException {
        var admission = processes.history(id);
        if (!id.equals(admission.admission().queryId())) throw new IllegalStateException("Unexpected query");
        return verify(admission, proof);
    }

    int verify(ProcessMetaAuthority.History history, ProcessMetaAuthority.Shuffle proof) throws IOException {
        var accepted = history.admission();
        if (!history.state().equals("QUEUED") || !accepted.explicitKey() || !accepted.keyDigest().equals(digest)
                || !accepted.event().equals(proof.event()) || accepted.fence() != proof.currentFence()) {
            throw new IllegalStateException("Original admission changed");
        }
        var checkpoint = JsonMapperFactory.shared().readTree(proof.evidence().getCheckpoint().newInput());
        int output = checkpoint.path("resultStage").asInt(-1);
        var inputs = checkpoint.path("resultProducers");
        int stage = compute ? inputs.path(0).asInt(-1) : output;
        String expected = accepted.queryId() + " " + proof.event() + " " + proof.currentFence() + " " + stage;
        if (output < 0 || stage < 0 || compute && (!inputs.isArray() || inputs.size() != 1
                || proof.evidence().getAllocationsList().stream().anyMatch(row -> row.getStage() == stage))
                || !Files.readString(marker).equals(expected)) {
            throw new IllegalStateException("Original proposal does not match its retained checkpoint");
        }
        return stage;
    }

    static List<Issuance> committedTasks(IndependentLocalProcesses processes, String queryId) throws IOException {
        return committedTasks(processes.shuffle(queryId), queryId);
    }

    static List<Issuance> committedTasks(ProcessMetaAuthority.Shuffle proof, String queryId) throws IOException {
        var committed = new ArrayList<Issuance>();
        for (var row : proof.evidence().getTasksList()) {
            var wire = row.getAdmissionSeal();
            var seal = TaskAdmissionSealRequest.parseFrom(wire);
            var attempt = seal.getAttempt();
            CanonicalTaskAdmissionSeals.validate(seal, attempt.getTaskId());
            var owner = attempt.getExecutionOwner();
            String digest = HexFormat.of().formatHex(row.getAttemptSha256().toByteArray());
            if (!wire.equals(seal.toByteString()) || !Sha256Digests.matchesSha256(attempt.toByteArray(), digest)
                    || !attempt.getQueryOrJobId().equals(queryId) || !attempt.hasWorkerExecutionIdentity()
                    || row.getEventId().size() != 16 || owner.getOwnerId().isBlank()
                    || owner.getOwnerIncarnation().isBlank() || row.getWorkerId().isBlank()
                    || owner.getFencingToken() <= 0 || owner.getFencingToken() > proof.currentFence()) {
                throw new IllegalStateException("Recorded Worker admission disagrees with its immutable journal");
            }
            var worker = WorkerExecutionIdentity.from(attempt.getWorkerExecutionIdentity());
            committed.add(new Issuance(attempt.getTaskId(), attempt.getStageId(), attempt.getPartitionId(),
                    owner.getFencingToken(), row.getWorkerId(), worker.admissionDomainId(), worker.incarnationId(),
                    Sha256Digests.sha256Hex(wire.toByteArray()), digest));
        }
        return List.copyOf(committed);
    }

    record Issuance(String taskId, int stageId, int partitionId, long ownerFence, String workerId,
            String workerAdmissionDomain, String workerIncarnation, String canonicalSealSha256,
            String canonicalAttemptSha256) {}

    @Override
    public void close() throws IOException {
        if (closed) return;
        if (!command.equals(Files.readString(armed))) throw new IOException("Original command changed");
        Files.delete(armed);
        Files.deleteIfExists(marker);
        closed = true;
    }
}
