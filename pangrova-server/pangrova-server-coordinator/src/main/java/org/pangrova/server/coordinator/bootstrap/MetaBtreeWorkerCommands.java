// SPDX-License-Identifier: Apache-2.0
package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.Any;
import com.google.protobuf.Message;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.pangrova.coordinator.metadata.LanceScalarIndexTransfer;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metastore.client.LanceOfficialBtreeIssuance;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence.Worker;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.server.bootstrap.VerifiedDatasetDeployment.ScalarPublication;

/** Join the authenticated Worker callback to the exact outstanding command. Only Meta grants the proof. */
final class MetaBtreeWorkerCommands {
    private final ConcurrentHashMap<RuntimeCommand, Pending> outstanding = new ConcurrentHashMap<>();

    private record Pending(Worker worker, Runnable requireOriginal, AtomicBoolean consumed, AtomicBoolean verified) {}

    void require(Worker worker, RuntimeCommand command) {
        var entry = outstanding.get(command);
        if (entry == null || !entry.worker().equals(worker) || !entry.consumed().compareAndSet(false, true)) {
            throw new SecurityException("Unknown or already consumed B-tree command");
        }
        entry.requireOriginal().run();
        if (outstanding.get(command) != entry) throw new SecurityException("B-tree dispatch has ended");
        entry.verified().set(true);
    }

    private static Worker identity(WorkerInfo worker) {
        var process = worker.workerExecutionIdentity();
        return new Worker(worker.workerId(), process.admissionDomainId(), process.incarnationId());
    }

    RuntimeCommandResponse dispatch(NativeDatasetControlClient client, WorkerInfo target, RuntimeCommand command,
            long deadline, Runnable requireOriginal) {
        var entry = new Pending(identity(target), requireOriginal, new AtomicBoolean(), new AtomicBoolean());
        if (outstanding.putIfAbsent(command, entry) != null) {
            throw new IllegalStateException("Already issued B-tree command");
        }
        try {
            var result = LanceScalarIndexTransfer.dispatch(client, target, command, deadline);
            if (!entry.verified().get()) throw new SecurityException("Worker omitted B-tree issuance proof");
            return result;
        } finally {
            outstanding.remove(command, entry);
        }
    }

    record Pair(MetaBtreeWorkerCommands commands, NativeDatasetControlClient client,
            TrustedScalarIndexCoordinatorRelease release, long epoch, Runnable requireCurrent) {
        ScalarPublication roles() {
            requireCurrent.run();
            return new ScalarPublication(release.producer().proof(), release.observer().proof());
        }

        Worker builder() { return identity(release.producer().worker()); }
        Worker observer() { return identity(release.observer().worker()); }

        RuntimeCommandResponse call(RuntimeCommandType type, Message payload, Instant deadline,
                LanceOfficialBtreeIssuance issuance, MetaCallDeadline workflow) {
            var target = switch (type) {
                case RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS,
                        RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_SCALAR_INDEX -> release.observer().worker();
                case RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX,
                        RUNTIME_COMMAND_TYPE_PUT_LANCE_SCALAR_INDEX_MEMBER,
                        RUNTIME_COMMAND_TYPE_RETIRE_LANCE_SCALAR_INDEX -> release.producer().worker();
                default -> throw new IllegalArgumentException("Not an original B-tree command");
            };
            requireCurrent.run();
            var command = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                    .setCommandType(type).setPayload(Any.pack(payload)).build();
            var result = commands.dispatch(client, target, command, deadline.toEpochMilli(), () -> {
                requireCurrent.run();
                issuance.requireOriginal(workflow);
                requireCurrent.run();
            });
            requireCurrent.run();
            return result;
        }
    }
}
