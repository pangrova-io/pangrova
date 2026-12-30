package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.ReadTaskApproval;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/** In-process handoff from the scheduler to the one authorized sender. Authority remains in Meta. */
final class MetaCdcIssuance {
    private final Map<String, Original> pending = new HashMap<>();

    record Original(MetaScheduledCdc.Grant grant, TaskAdmissionSealRequest seal, ByteString selection,
                    Instant expiresAt) {}

    synchronized void prepare(MetaScheduledCdc.Grant grant, TaskRequest request, IcebergInputReader.Target table,
            IcebergInputReader.Input input) {
        var approval = ReadTaskApproval.icebergCdc(table, input, request);
        var run = grant.origin();
        var actor = grant.initial().subject();
        var attempt = request.getAttempt();
        var range = request.getCdcIngest().getRanges(0);
        var id = attempt.getQueryOrJobId();
        if (!grant.anchor().executionId().equals(id) || !grant.initial().owner().anchor().equals(grant.anchor())
                || !id.equals(run.queryId(actor.tenant())) || !actor.tenant().equals(table.tenant())
                || !actor.principal().equals(table.principal())
                || !grant.tableUuid().equals(input.uuid())
                || run.authorizationRevision() != table.authorizationRevision()
                || !Long.toString(run.streamEpoch()).equals(request.getCdcIngest().getSourceOwnershipEpoch())
                || !run.topicDigest().equals(Sha256Digests.sha256Hex(range.getTopic()))
                || run.partition() != range.getPartition() || run.start() != range.getStartOffset()
                || run.end() != range.getEndOffset() || grant.controlEpoch() != attempt.getControlEpoch()) {
            throw new SecurityException("CDC task differs from its scheduled window");
        }
        var now = Instant.now();
        pending.values().removeIf(value -> !now.isBefore(value.expiresAt()));
        var seal = CanonicalTaskAdmissionSeals.create(request);
        var expiry = input.expiresAt().isBefore(grant.initial().admissionExpiry())
                ? input.expiresAt() : grant.initial().admissionExpiry();
        if (!now.isBefore(expiry) || !attempt.hasWorkerExecutionIdentity()
                || pending.size() >= CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS
                || pending.putIfAbsent(id, new Original(grant, seal, approval, expiry)) != null) {
            throw new SecurityException("CDC dispatch has no available original slot");
        }
    }

    synchronized Original take(TaskAdmissionSealRequest seal, long term) {
        var id = seal.getAttempt().getQueryOrJobId();
        var original = pending.get(id);
        if (original == null || !original.seal().equals(seal) || original.grant().origin().term() != term
                || !Instant.now().isBefore(original.expiresAt())) {
            throw new SecurityException("Missing or stale original CDC issuance");
        }
        pending.remove(id);
        return original;
    }
}
