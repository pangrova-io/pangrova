package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.CompactionObjectLedger;
import org.pangrova.metastore.client.CompactionObjectLedger.Admitted;
import org.pangrova.metastore.client.CompactionObjectLedger.Successor;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/** A single table run and its authority for either the original owner or an exact successor. */
record MetaCompactionObjectSession(CoordinatorMetaRuntime runtime, CompactionObjectLedger header,
        Optional<Recovery> recovery) {
    private static final Duration CALL = Duration.ofSeconds(5);

    record Recovery(ExecutionAnchor claim, LeaseEntry lease, Runnable checkpoint) {
        Successor successor() {
            var prefix = claim.ownerId() + ":";
            if (!lease.holderId().startsWith(prefix)) throw new IllegalStateException("Foreign table lease");
            return new Successor(lease.epoch(), UUID.fromString(lease.holderId().substring(prefix.length())));
        }
    }

    Optional<Admitted> read() {
        Instant deadline = MetaCallDeadline.absoluteAfter(CALL);
        var workflow = MetaCallDeadline.start(deadline, CALL);
        runtime.requireExistingExecutionLease(workflow);
        return header.read(runtime.compactionPage(), deadline, workflow);
    }

    CompactionObjectLedger ledger() {
        return read().orElseThrow(() -> new IllegalStateException("Missing compaction admission")).ledger();
    }

    record Call(DdlOwner owner, Optional<Successor> successor, Instant deadline, MetaCallDeadline workflow) {}

    Call call() {
        Instant deadline = MetaCallDeadline.absoluteAfter(CALL);
        var workflow = MetaCallDeadline.start(deadline, CALL);
        var execution = header.key().run().toString();
        recovery.ifPresent(valueFence -> valueFence.checkpoint().run());
        var anchor = recovery.map(Recovery::claim)
                .orElseGet(() -> runtime.currentReadOwner(execution, deadline, workflow));
        var owner = MetaQueryOwner.from(runtime).requireOwner(anchor, execution, deadline);
        return new Call(owner, recovery.map(Recovery::successor), deadline, workflow);
    }

    void commit(CompactionObjectLedger value, boolean check) {
        commit(value, check, false);
    }

    void commit(CompactionObjectLedger value, boolean check, boolean requiresPermit) {
        if (!value.key().equals(header.key()) || !value.group().equals(header.group())
                || !value.input().equals(header.input()) || !value.fingerprint().equals(header.fingerprint())) {
            throw new SecurityException("Compaction ledger changed the original admission");
        }
        var call = call();
        value.commit(runtime.compactionPage(), call.owner(), call.successor(), check, requiresPermit,
                call.deadline(), call.workflow());
    }

    Instant admit() {
        var original = read();
        if (original.isPresent()) commit(original.orElseThrow().ledger(), true);
        else {
            commit(header, false);
            original = read();
        }
        return original.orElseThrow().admittedAt();
    }

    Instant admittedAt() {
        var original = read().orElseThrow(() -> new IllegalStateException("Compaction input not recorded"));
        commit(original.ledger(), true);
        return original.admittedAt();
    }

    void requireCurrent() {
        commit(ledger(), true);
    }

}
