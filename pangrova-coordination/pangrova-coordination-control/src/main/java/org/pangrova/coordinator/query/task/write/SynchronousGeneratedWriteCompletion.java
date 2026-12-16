package org.pangrova.coordinator.query.task.write;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.task.observation.SynchronousInsertObservation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.write.NativeWriteMetadataReceipts;
import org.pangrova.security.api.authorization.SynchronousGeneratedWrite;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.util.Arrays;

/** Joins a previously admitted synchronous plan to the original winning task's physical Native output. */
final class SynchronousGeneratedWriteCompletion {
    private SynchronousGeneratedWriteCompletion() {}

    static WriteAuthorizationReceipt observe(WriteAuthorizationReceipt original, ConnectorSession session,
            byte[] allocation, TaskRequest task, TaskStatusReport report, byte[] manifest) {
        var scope = DeferredAuthorizationScopeCodec.decode(original.authorizationScope());
        var definition = scope.definitionSnapshot().orElseThrow();
        var plan = DeferredAuthorizationScopeCodec.synchronousWrite(original).orElseThrow().plan();
        var actual = report.terminalEvidence();
        if (actual == null || !report.taskId().equals(task.getAttempt().getTaskId())
                || !report.queryId().equals(plan.executionId())) {
            throw new IllegalArgumentException("Synchronous INSERT has no exact original Native terminal report");
        }
        NativeWriteMetadataReceipts.require(task, actual.report(), manifest);
        requireIssuedInput(original, session, allocation, task, plan);
        for (var target : plan.targets()) {
            var matched = task.getOperatorBindingsList().stream().filter(binding ->
                    binding.getPlanNodeId().equals(target.invocationId())).toList();
            if (matched.size() != 1) {
                throw new IllegalArgumentException("Synchronous INSERT lost its exact governed model invocation");
            }
            var binding = matched.get(0);
            SynchronousInsertObservation.requireModel(target, definition, binding);
            var policy = binding.getExecutionPolicy();
            if (!policy.getIdempotencyKey().equals(plan.executionId() + ":0:0:" + target.invocationId())
                    || policy.getDeadlineEpochMs() != task.getDeadlineEpochMs()) {
                throw new IllegalArgumentException("Synchronous INSERT invocation differs from its issued task");
            }
        }
        var attempt = task.getAttempt();
        var completion = new SynchronousGeneratedWrite.Completion(attempt.getTaskId(), attempt.getPlanEpoch(),
                attempt.getAttemptId(), attempt.getFencingToken(), Sha256Digests.sha256Hex(task.toByteArray()),
                Sha256Digests.sha256Hex(actual.bytes().toByteArray()), Sha256Digests.sha256Hex(manifest));
        return DeferredAuthorizationScopeCodec.completeSynchronousWrite(original, completion);
    }

    private static void requireIssuedInput(WriteAuthorizationReceipt original, ConnectorSession session,
            byte[] allocation, TaskRequest task, SynchronousGeneratedWrite.Plan plan) {
        var attempt = task.getAttempt();
        var write = task.getExecutionOptions().getWrite();
        var checksum = ProtocolChecksums.sha256(task.getSubstraitPlan());
        if (!attempt.getQueryOrJobId().equals(plan.executionId()) || attempt.getStageId() != 0
                || attempt.getPartitionId() != 0 || !task.getExecutionOptions().hasWrite()
                || !"INSERT".equals(write.getWriteMode())
                || !write.getTargetTable().equals(original.declaration().table().toString())
                || !Arrays.equals(allocation, write.getOutputBinding().toByteArray())
                || !session.getUser().equals(task.getSecurity().getPrincipal())
                || !task.getSecurity().getTenantId().equals(session.getProperties().get("tenant_id"))
                || !checksum.equals(task.getSubstraitPlanChecksum())
                || !plan.planSha256().equals(java.util.HexFormat.of().formatHex(checksum.getDigest().toByteArray()))) {
            throw new IllegalArgumentException("Synchronous INSERT output differs from its original write allocation");
        }
    }
}
