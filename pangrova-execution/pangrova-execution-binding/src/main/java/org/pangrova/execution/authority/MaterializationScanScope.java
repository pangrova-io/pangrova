package org.pangrova.execution.authority;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.rest.config.WriteConfig;
import org.pangrova.protocol.rest.task.ExecutionOwnerIdentity;
import org.pangrova.query.api.session.QuerySession;

import java.util.Base64;
import java.util.Objects;
import java.util.UUID;

/** Internal live stage evidence issued after the original durable plan admission, never a client read fence. */
@Internal
public record MaterializationScanScope(UUID attemptId, String executionId, String tenantId, String principal,
        String target, String outputSha256, ExecutionOwnerIdentity owner, long controlEpoch,
        QuerySession.SnapshotReadFence fence) {
    public MaterializationScanScope {
        Objects.requireNonNull(attemptId, "attemptId");
        Objects.requireNonNull(executionId, "executionId");
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(principal, "principal");
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(owner, "owner");
        if (!Sha256Digests.isSha256Hex(outputSha256) || controlEpoch <= 0) {
            throw new IllegalArgumentException("Invalid admitted output or control term");
        }
    }

    /** Checks exact current live query and source selection without weakening ordinary read-only session rules. */
    public void requireSession(QuerySession session) {
        if (!session.internalMaterializationExecution() || session.queryAuthority().isEmpty()
                || session.snapshotReadFence().isPresent() || session.stageImportWrite().isPresent()
                || session.sqlSessionAdmission().isPresent() || !session.sourceIncrementalRanges().isEmpty()
                || !executionId.equals(session.queryId()) || !tenantId.equals(session.tenantId())
                || session.userIdentity() == null || !principal.equals(session.userIdentity().principal())
                || session.sourceSnapshots().size() != fence.sourceCount()) {
            throw new IllegalStateException("Internal materialization scan scope differs from its issued live query");
        }
        session.sourceSnapshots().forEach((name, snapshot) -> {
            if (fence.requireSource(name).snapshot() != snapshot) {
                throw new IllegalStateException("Materialization scan scope differs from its selected snapshot");
            }
        });
    }

    /** The exact candidate allocation serialized for tasks is the original admitted output. */
    public void requireWrite(QuerySession session, WriteConfig write) {
        requireSession(session);
        if (write == null || !"INSERT".equals(write.writeMode()) || !target.equals(write.targetTable())
                || write.outputBindingBase64() == null || !write.partitionSpec().isEmpty()
                || !Sha256Digests.matchesSha256(Base64.getDecoder().decode(write.outputBindingBase64()),
                        outputSha256)) {
            throw new IllegalStateException("Materialization dispatch differs from its admitted output allocation");
        }
    }
}
