package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.StorageType;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.Approval;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metastore.client.WriteQualityRules.Original;
import org.pangrova.metastore.client.WriteQualityRules.Proof;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.function.Supplier;

/** One rejected gate original. Never select files by listing, mutable key, filename suffix or latest version. */
final class MetaRejectedInsert {
    private static final Logger LOG = LoggerFactory.getLogger(MetaRejectedInsert.class);

    private MetaRejectedInsert() {}

    static void bind(QueryStateMachine state, Original original, WriteCommitEntry intent, Approval approval,
            Supplier<ExecutionAnchor> grant, Proof proof) {
        var owner = original.owner().anchor();
        var receipt = IcebergWorkerWriteReceipt.decode(intent.fragments().get(0));
        var issued = receipt.seal().getAttempt();
        var writer = issued.getExecutionOwner();
        if (!owner.executionId().equals(issued.getQueryOrJobId()) || !owner.ownerId().equals(writer.getOwnerId())
                || !owner.ownerIncarnation().equals(writer.getOwnerIncarnation())
                || owner.fencingToken() != writer.getFencingToken() || !owner.equals(state.journalGrant())
                || !intent.commitFingerprint().equals(original.commitFingerprint())
                || !intent.authorizationReceipt().equals(approval.receipt())
                || !approval.tableUuid().equals(original.scope().tableUuid().toString())) {
            throw new SecurityException("Rejected Worker receipt differs from the elected INSERT");
        }
        state.bindRejectedWriteCleanup(state.journalGrant(),
                () -> reclaim(approval, owner, receipt, proof, grant));
    }

    private static void reclaim(Approval approval, ExecutionAnchor owner, IcebergWorkerWriteReceipt receipt,
            Proof proof, Supplier<ExecutionAnchor> grant) {
        var current = MetaManagedInsert.requireStaging(approval, owner.executionId(), approval.tableUuid());
        var route = current.route();
        var object = receipt.object();
        var generation = HexFormat.of().formatHex(receipt.seal().getCanonicalRequestChecksum()
                .getDigest().toByteArray());
        if (!route.requireRevisionPath(StorageType.S3, object.revision())
                .equals("data/attempt-" + generation + ".parquet")) {
            throw new SecurityException("Rejected Worker output differs from the sealed attempt");
        }
        Runnable requireOwner = () -> {
            current.access().requireLive();
            var active = grant.get();
            if (!MetaWriteQualityGate.currentGrant(owner, active) || !active.expiresAt().isAfter(Instant.now())) {
                throw new SecurityException("Rejected INSERT lost its original grant");
            }
        };
        requireOwner.run();
        try (var providers = ObjectStoreProviders.openExplicit(route.profile())) {
            var evidence = providers.accessor(route.profile()).reclaimRevisionWithEvidence(route,
                    object.revision(), object.sha256(), requireOwner);
            if (!evidence.revision().equals(object.revision()) || !object.sha256().equals(evidence.checksumSha256())) {
                throw new SecurityException("Rejected INSERT received a different reclaim receipt");
            }
            LOG.info("event=managed_insert_reclaimed execution={} gateRevision={} observation={}",
                    owner.executionId(), proof.appliedRevision(), evidence.observation());
        } catch (IOException failure) {
            throw new UncheckedIOException("Rejected INSERT exact object retirement is unconfirmed", failure);
        }
    }
}
