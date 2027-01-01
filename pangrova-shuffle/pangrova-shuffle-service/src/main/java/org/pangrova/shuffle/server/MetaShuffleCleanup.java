package org.pangrova.shuffle.server;

import org.pangrova.protocol.meta.v1.ReadShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ShuffleCustodyScope.Phase;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.shuffle.server.ShuffleServiceModel.CleanupCommand;
import org.pangrova.shuffle.server.ShuffleServiceModel.CleanupLease;
import org.pangrova.shuffle.server.ShuffleServiceModel.CleanupPlan;
import org.pangrova.shuffle.server.ShuffleServiceModel.CleanupReceipt;
import org.pangrova.shuffle.server.ShuffleServiceModel.CleanupStart;

import java.util.List;
import java.util.Optional;

/** Durable per-query cleanup leases and post-retirement compensation. */
abstract class MetaShuffleCleanup implements ShuffleCleanupStore {
    final MetaShuffleClient client;

    MetaShuffleCleanup(MetaShuffleClient client) {
        this.client = client;
    }

    String next(String after) {
        var response = client.read(ReadShuffleCustodyRequest.newBuilder().setNextAfter(after));
        if (response.getMissing()) return null;
        String key = response.getNextQueryId();
        if (key.isEmpty() || key.equals(after)) {
            throw new IllegalStateException("invalid shuffle cleanup cursor");
        }
        return key;
    }

    ShuffleCustodyState scope(String query) {
        var response = client.read(ReadShuffleCustodyRequest.newBuilder().setQueryId(query));
        if (!response.hasScope() || !query.equals(response.getScope().getOwner().getQueryId())) {
            throw new SecurityException("no exact shuffle custody scope");
        }
        return new ShuffleCustodyState(client, response.getScope(), MetaShuffleStore.millis(
                response.getCut().getObservedAt()));
    }

    List<String> activeIds(String query) {
        return scope(query).scope.getAllocationIdList();
    }

    abstract void requireCleanupOwner(ShuffleCustodyState cut, ExecutionOwnerIdentity owner);

    private static CleanupReceipt receipt(ShuffleCustodyState cut) {
        if (cut.generation > cut.owner.getFencingToken()) {
            throw new IllegalStateException("shuffle revocation is newer than its custody owner");
        }
        return new CleanupReceipt(cut.query, cut.generation, cut.retiredAt, cut.uncertain);
    }

    private static long blockedUntil(ShuffleCustodyState cut) {
        return cut.items.values().stream().mapToLong(item -> MetaShuffleBatches.recoveryAfter(item.inventory))
                .max().orElse(0);
    }

    @Override
    public CleanupStart beginCleanup(CleanupCommand command, CleanupLease lease) {
        var cut = scope(command.queryId());
        if (cut.scope.getPhase() == Phase.CLEANED) {
            // A lost reply may outlive both the server and the issuing Coordinator.
            // Only a currently live owner may read this immutable receipt.
            requireCleanupOwner(cut, command.owner());
            return receipt(cut);
        }
        return claim(cut, command, lease);
    }

    @Override
    public Optional<CleanupPlan> beginExpiredCleanup(CleanupLease lease) {
        for (String id = next(""); id != null; id = next(id)) {
            var cut = scope(id);
            if (cut.scope.getPhase() == Phase.CLEANED || cut.leaseUntil > cut.now
                    || cut.scope.getPhase() == Phase.ACTIVE && cut.expires > cut.now) {
                continue;
            }
            cut.dropExpired();
            if (!cut.pins.isEmpty() || blockedUntil(cut) > cut.now) continue;
            return Optional.of(claim(cut, null, lease));
        }
        return Optional.empty();
    }

    private CleanupPlan claim(ShuffleCustodyState cut, CleanupCommand command, CleanupLease lease) {
        cut.dropExpired();
        long blocked = blockedUntil(cut);
        if (!cut.pins.isEmpty() || blocked > cut.now) {
            if (command != null && cut.scope.getPhase() == Phase.ACTIVE) {
                cut.generation = command.owner().getFencingToken();
                cut.publish(client, 2, command.owner(), lease.expiresAtMs());
            }
            throw new IllegalStateException("shuffle custody is still protected");
        }
        if (cut.leaseUntil > cut.now) {
            throw new IllegalStateException("shuffle custody is still protected");
        }
        boolean active = cut.scope.getPhase() == Phase.ACTIVE;
        cut.lease = lease.owner();
        cut.leaseUntil = lease.expiresAtMs();
        if (!cut.uncertain && blocked != 0) {
            cut.uncertain = true;
            for (var item : cut.items.values()) {
                item.terminalSweep = MetaShuffleBatches.recoveryAfter(item.inventory) == 0;
                if (!item.terminalSweep) item.sweepDue = cut.now;
            }
        }
        // The revocation generation belongs to the execution fence. A custody
        // revision orders Raft writes and is unrelated to a Coordinator takeover.
        if (active) cut.generation = (command == null ? cut.owner : command.owner()).getFencingToken();
        if (command != null) {
            cut.publish(client, active ? 2 : 9, command.owner(), cut.leaseUntil);
        } else {
            cut.publish(client, active ? 3 : 4, null, cut.leaseUntil);
        }
        return new CleanupPlan(cut.query, cut.lease, cut.uncertain);
    }

    private ShuffleCustodyState current(CleanupPlan plan) {
        var cut = scope(plan.queryId());
        if (!cut.lease.equals(plan.leaseOwner()) || cut.leaseUntil <= cut.now
                || cut.scope.getPhase() != Phase.CLEANING || plan.recoverWrites() != cut.uncertain) {
            throw new SecurityException("shuffle cleanup lease expired or replaced");
        }
        return cut;
    }

    @Override
    public List<String> cleanupShuffles(CleanupPlan plan, String after, int limit, CleanupLease lease) {
        if (limit < 1) throw new IllegalArgumentException("empty cleanup page");
        var cut = current(plan);
        renew(cut, lease);
        return cut.items.keySet().stream().filter(id -> after == null || id.compareTo(after) > 0).limit(limit).toList();
    }

    @Override
    public void renewCleanup(CleanupPlan plan, CleanupLease lease) {
        renew(current(plan), lease);
    }

    private void renew(ShuffleCustodyState cut, CleanupLease lease) {
        if (!lease.owner().equals(cut.lease)) throw new SecurityException("different cleanup owner");
        long deadline = cut.leaseUntil;
        cut.leaseUntil = Math.max(deadline, lease.expiresAtMs());
        cut.publish(client, 4, null, deadline);
    }

    @Override
    public CleanupReceipt completeCleanup(CleanupPlan plan) {
        var cut = current(plan);
        cut.retiredAt = cut.now;
        cut.publish(client, 5, null, cut.leaseUntil);
        return receipt(cut);
    }

    @Override
    public Optional<String> claimUncertainSweep(String owner, long duration) {
        if (owner.isBlank() || duration <= 0) throw new IllegalArgumentException("invalid shuffle sweep lease");
        for (String id = next(""); id != null; id = next(id)) {
            var cut = scope(id);
            if (cut.scope.getPhase() != Phase.CLEANED || !cut.uncertain) continue;
            for (var candidate : cut.items.entrySet()) {
                var entry = candidate.getValue();
                // A terminal claim interrupted before completion still has an owner.
                if (entry.sweepDue > cut.now || entry.terminalSweep && entry.sweepOwner.isEmpty()) continue;
                entry.sweepOwner = owner;
                entry.terminalSweep = MetaShuffleBatches.recoveryAfter(entry.inventory) == 0;
                entry.sweepDue = Math.addExact(cut.now, duration);
                cut.publish(client, 6, null, entry.sweepDue);
                return Optional.of(candidate.getKey());
            }
        }
        return Optional.empty();
    }

    private void updateSweep(String shuffle, String owner, long duration, boolean completed) {
        for (String id = next(""); id != null; id = next(id)) {
            var cut = scope(id);
            var entry = cut.items.get(shuffle);
            if (entry == null) continue;
            if (!cut.uncertain || cut.scope.getPhase() != Phase.CLEANED || owner.isEmpty()
                    || !owner.equals(entry.sweepOwner) || entry.sweepDue <= cut.now || duration <= 0) {
                throw new SecurityException("invalid or expired shuffle sweep lease");
            }
            long until = entry.sweepDue;
            if (completed) entry.sweepOwner = "";
            // The cleanup receipt records the original handoff. Only the claimed
            // prefix retires and only if it was settled before the listing began.
            entry.sweepDue = completed && entry.terminalSweep ? 0 : Math.addExact(cut.now, duration);
            cut.publish(client, 6, null, until);
            return;
        }
        throw new SecurityException("missing shuffle sweep tombstone");
    }

    @Override
    public void renewUncertainSweep(String id, String owner, long duration) {
        updateSweep(id, owner, duration, false);
    }

    @Override
    public void completeUncertainSweep(String id, String owner, long interval) {
        updateSweep(id, owner, interval, true);
    }
}
