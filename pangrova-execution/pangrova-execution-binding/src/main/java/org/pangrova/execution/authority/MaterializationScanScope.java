package org.pangrova.execution.authority;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.execution.api.stage.MaterializationReadScope;
import org.pangrova.protocol.rest.config.WriteConfig;
import org.pangrova.protocol.rest.task.ExecutionOwnerIdentity;
import org.pangrova.query.api.session.QuerySession;

import java.util.Base64;
import java.util.Objects;
import java.util.Map;
import java.util.HashMap;
import java.util.Optional;
import java.util.UUID;

/** Internal live stage evidence issued after the original durable plan admission, never a client read fence. */
@Internal
public record MaterializationScanScope(UUID attemptId, String executionId, String tenantId, String principal,
        String target, String outputSha256, ExecutionOwnerIdentity owner, long controlEpoch,
        MaterializationReadScope readScope, Optional<AppendAuthority> appendAuthority) {
    public MaterializationScanScope {
        Objects.requireNonNull(attemptId, "attemptId");
        Objects.requireNonNull(executionId, "executionId");
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(principal, "principal");
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(readScope, "readScope");
        Objects.requireNonNull(appendAuthority, "appendAuthority");
        var range = readScope.sources().stream().filter(MaterializationReadScope.AppendMember.class::isInstance)
                .findFirst();
        if (range.isPresent() != appendAuthority.isPresent()
                || appendAuthority.filter(append -> !append.name().equals(range.orElseThrow().name())
                        || !tenantId.equals(append.target().tenant()))
                        .isPresent()) {
            throw new IllegalArgumentException("Materialization append authority differs from original held range");
        }
        Objects.requireNonNull(owner, "owner");
        if (!Sha256Digests.isSha256Hex(outputSha256) || controlEpoch <= 0) {
            throw new IllegalArgumentException("Invalid admitted output or control term");
        }
    }

    /** Live re-observation of the original connector append proof; never another durable receipt. */
    public record AppendAuthority(String name, PinnedSource before, PinnedSource target,
            ChangeSetPlan changeSet, ChangeProof proof) {
        public AppendAuthority {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(changeSet, "changeSet");
            Objects.requireNonNull(proof, "proof");
            changeSet.requirePinnedEndpoints(before, target);
            if (changeSet.mode() != ChangeSetMode.APPEND_ONLY || proof.mode() != ChangeSetMode.APPEND_ONLY
                    || !proof.complete() || !proof.source().equals(changeSet.source())
                    || !proof.fromToken().equals(before.snapshot().snapshotToken())
                    || !proof.toToken().equals(target.snapshot().snapshotToken())) {
                throw new IllegalArgumentException(
                        "Append materialization requires its original complete connector proof");
            }
        }
    }

    /** Checks exact current live query and source selection without weakening ordinary read-only session rules. */
    public void requireSession(QuerySession session) {
        if (!session.internalMaterializationExecution() || session.queryAuthority().isEmpty()
                || session.snapshotReadFence().isPresent() || session.stageImportWrite().isPresent()
                || session.sqlSessionAdmission().isPresent()
                || !executionId.equals(session.queryId()) || !tenantId.equals(session.tenantId())
                || session.userIdentity() == null || !principal.equals(session.userIdentity().principal())) {
            throw new IllegalStateException("Internal materialization scan scope differs from its issued live query");
        }
        Map<String, Long> snapshots = new HashMap<>();
        Map<String, SnapshotRange> ranges = new HashMap<>();
        for (var member : readScope.sources()) {
            if (member instanceof MaterializationReadScope.AppendMember append) {
                ranges.put(member.name(), new SnapshotRange(append.beforeSnapshot(), member.selected().snapshot()));
            } else {
                snapshots.put(member.name(), member.selected().snapshot());
            }
        }
        if (!session.sourceSnapshots().equals(snapshots) || !session.sourceIncrementalRanges().equals(ranges)) {
            throw new IllegalStateException("Materialization scan scope differs from its selected snapshot or range");
        }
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
