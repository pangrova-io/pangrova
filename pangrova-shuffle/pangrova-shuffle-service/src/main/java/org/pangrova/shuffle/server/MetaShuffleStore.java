package org.pangrova.shuffle.server;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ReadShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ShuffleCustodyOwner;
import org.pangrova.protocol.meta.v1.ShuffleCustodyScope.Phase;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.api.ShuffleCommitReceipt.ReadRange;
import org.pangrova.shuffle.checksum.ShuffleChecksums;
import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.shuffle.security.enums.CapabilityOperation;
import org.pangrova.shuffle.server.ShuffleObjectStorage.ManifestWriteReceipt;
import org.pangrova.shuffle.server.ShuffleServiceModel.Allocation;
import org.pangrova.shuffle.server.ShuffleServiceModel.AllocationIdentity;
import org.pangrova.shuffle.server.ShuffleServiceModel.AllocationShape;
import org.pangrova.shuffle.server.ShuffleServiceModel.FinalizeCommand;
import org.pangrova.shuffle.server.ShuffleServiceModel.FinalizeResult;
import org.pangrova.shuffle.server.ShuffleServiceModel.FinalizedObservation;
import org.pangrova.shuffle.server.ShuffleServiceModel.RegisterCommand;
import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

/** The authenticated Shuffle process is the sole writer of its typed custody inventory. */
final class MetaShuffleStore extends MetaShuffleCleanup implements ShuffleLifecycleStore, MetaShuffleLedger {
    private final MetaShuffleBatches batches;
    // Release is local to the original stream. Its durable expiry and owner live in Meta.
    private final ConcurrentHashMap<UUID, String> reads = new ConcurrentHashMap<>();

    static MetaShuffleStore create(ShuffleServiceConfig config) throws IOException {
        return new MetaShuffleStore(new MetaShuffleClient(config));
    }

    private MetaShuffleStore(MetaShuffleClient client) {
        super(client);
        batches = new MetaShuffleBatches(this);
    }

    ShuffleBatchStore batchStore() {
        return batches;
    }

    void requireObjectNamespace(ShuffleServiceConfig.ObjectStorage storage) {
        client.bind(storage);
    }

    private static String string(DataInputStream input) throws IOException {
        return new String(input.readNBytes(input.readUnsignedShort()), StandardCharsets.UTF_8);
    }

    private RegisterCommand binding(String id) {
        var result = client.read(ReadShuffleCustodyRequest.newBuilder().setAllocationId(id));
        if (result.getMissing()) {
            return null;
        }
        try (var input = new DataInputStream(new ByteArrayInputStream(result.getBinding().toByteArray()))) {
            String key = string(input);
            String query = string(input);
            var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId(string(input))
                    .setOwnerIncarnation(string(input)).setFencingToken(input.readLong()).build();
            int stage = input.readInt();
            long epoch = input.readLong();
            var shape = new AllocationShape(input.readInt(), input.readInt(), input.readNBytes(32));
            long expiry = input.readLong();
            if (!key.equals(id) || input.read() >= 0 || expiry <= 0) {
                throw new IOException("invalid shuffle allocation binding");
            }
            return new RegisterCommand(id, query, stage, epoch, owner, shape, expiry);
        } catch (IOException corrupt) {
            throw new IllegalStateException("invalid Meta shuffle allocation", corrupt);
        }
    }

    private static Allocation allocation(ShuffleCustodyState cut, RegisterCommand command) {
        String id = command.requestedShuffleId();
        var item = cut.items.get(id);
        if (item == null || !cut.owner.equals(command.owner()) || !cut.query.equals(command.queryId())) {
            throw new SecurityException("shuffle binding does not belong to this custody scope");
        }
        var state = cut.scope.getPhase() != Phase.ACTIVE ? ShuffleAllocationState.CLEANING
                : item.finalized ? ShuffleAllocationState.FINALIZED : ShuffleAllocationState.REGISTERED;
        var identity = new AllocationIdentity(id, cut.query, command.stageId(), command.planEpoch());
        return new Allocation(identity, cut.owner, command.shape(),
                Math.max(item.expires, command.capabilityExpiresAtMs()), cut.expires, item.version, state);
    }

    @Override
    public Allocation register(RegisterCommand command) {
        String id = command.requestedShuffleId();
        if (id.isEmpty()) {
            byte[] identity = MetaShuffleClient.bytes(out -> {
                MetaShuffleClient.text(out, command.queryId());
                out.writeInt(command.stageId());
                out.writeLong(command.planEpoch());
            });
            id = "s-" + HexFormat.of().formatHex(ShuffleChecksums.sha256(identity));
        }
        client.register(id, command);
        return findAllocation(id).orElseThrow(() -> new IllegalStateException("shuffle registration not active"));
    }

    @Override
    public Optional<Allocation> findAllocation(String id) {
        var selected = binding(id);
        if (selected == null) return Optional.empty();
        var cut = scope(selected.queryId());
        return cut.scope.getPhase() == Phase.ACTIVE ? Optional.of(allocation(cut, selected)) : Optional.empty();
    }

    static long millis(AnchorInstant t) {
        if (!t.hasEpochSecond() || !t.hasNano() || t.getNano() < 0 || t.getNano() >= 1_000_000_000) {
            throw new IllegalStateException("invalid shuffle authority timestamp");
        }
        return Instant.ofEpochSecond(t.getEpochSecond(), t.getNano()).toEpochMilli();
    }

    private record Lease(ShuffleCustodyOwner owner, long expires, int recovery, boolean sealed) {}

    private Lease ownership(String query, ExecutionOwnerIdentity owner) {
        var request = ShuffleCustodyOwner.newBuilder().setQueryId(query).setOwnerId(owner.getOwnerId())
                .setOwnerIncarnation(owner.getOwnerIncarnation()).setFencingToken(owner.getFencingToken());
        var view = client.read(ReadShuffleCustodyRequest.newBuilder().setLiveOwner(request));
        if (!view.hasOwnerExpiresAt() || !view.hasRecoveryState() || !view.hasSealed()
                || view.getRecoveryState() < 0 || view.getRecoveryState() > 2) {
            throw new SecurityException("Missing execution recovery or Shuffle seal state");
        }
        return new Lease(request.build(), millis(view.getOwnerExpiresAt()), view.getRecoveryState(), view.getSealed());
    }

    private Lease dataLease(String query, ExecutionOwnerIdentity owner) {
        var grant = ownership(query, owner);
        if (grant.sealed()) throw new SecurityException("shuffle authority denied after terminal seal");
        return grant;
    }

    @Override
    public void requireLiveOwner(String query, ExecutionOwnerIdentity owner) {
        dataLease(query, owner);
    }

    static void requireRetention(long expiry, long now) {
        if (expiry <= now) throw new SecurityException("Original Shuffle retention expired");
    }

    private Snapshot select(String id, TaskAttemptId producer, ExecutionOwnerIdentity observer, boolean retiring) {
        var command = binding(id);
        if (command == null) {
            if (retiring) return null;
            throw new IllegalStateException("shuffle allocation not found");
        }
        var cut = scope(command.queryId());
        var allocation = allocation(cut, command);
        long expiry = 0;
        long proofRevision = 0;
        if (!retiring) {
            if (cut.scope.getPhase() != Phase.ACTIVE) {
                throw new SecurityException(producer == null
                        ? "shuffle allocation is not active" : "shuffle allocation is not writable");
            }
            if (observer != null) requireRetention(cut.expires, cut.now);
            if (observer != null && observer.getFencingToken() <= cut.owner.getFencingToken()) {
                throw new SecurityException("shuffle observation requires a successor and sealed data");
            }
            // A successor may check the exact original publication after the terminal seal.
            // Observation grants no data window, writer authority or control renewal.
            var grant = observer == null ? dataLease(cut.query, cut.owner) : ownership(cut.query, observer);
            expiry = grant.expires();
            if (producer != null && grant.recovery() != 0) {
                var proof = ShuffleRecoveryAccess.load(client, grant.owner());
                long until = proof.requireIssuedWriter(allocation, producer, cut.now);
                expiry = Math.min(expiry, until);
                proofRevision = proof.revision();
            } else if (producer != null) {
                expiry = Math.min(expiry, cut.requireGrant(id, CapabilityOperation.WRITE, producer));
            }
        }
        return new Snapshot(allocation, cut.scope.getRevision(), cut.now, expiry, cut.items.get(id).inventory,
                proofRevision);
    }

    @Override
    public Snapshot read(String id) {
        return select(id, null, null, false);
    }

    @Override
    public Snapshot readProducer(String id, TaskAttemptId task) {
        return select(id, java.util.Objects.requireNonNull(task), null, false);
    }

    @Override
    public Snapshot readOriginal(String id, ExecutionOwnerIdentity observingOwner) {
        return select(id, null, java.util.Objects.requireNonNull(observingOwner), false);
    }

    @Override
    public Snapshot readRetiring(String id) {
        return select(id, null, null, true);
    }

    @Override
    public Snapshot readRetired(String id) {
        var snapshot = readRetiring(id);
        if (snapshot == null) return null;
        var cut = scope(snapshot.allocation().identity().queryId());
        return cut.scope.getRevision() == snapshot.revision() && cut.scope.getPhase() == Phase.CLEANED
                ? snapshot : null;
    }

    private ShuffleCustodyState checked(Snapshot expected) {
        var cut = scope(expected.allocation().identity().queryId());
        if (cut.scope.getRevision() != expected.revision() || !cut.owner.equals(expected.allocation().owner())) {
            throw new IllegalStateException("concurrent shuffle inventory change");
        }
        return cut;
    }

    @Override
    public void commit(Snapshot expected, byte[] updated, boolean metadataChanged, boolean finalized,
                       long validUntilMs) {
        var cut = checked(expected);
        var item = cut.items.get(expected.allocation().identity().shuffleId());
        if (cut.scope.getPhase() != Phase.ACTIVE || item.finalized || finalized && !metadataChanged) {
            throw new IllegalStateException("shuffle publication is closed");
        }
        if (metadataChanged) item.version = Math.addExact(item.version, 1);
        item.finalized = finalized;
        item.inventory = updated.clone();
        cut.publish(client, expected.proofRevision() > 0 ? 10 : 1, cut.owner,
                Math.min(validUntilMs, expected.ownerExpiresMs()), expected.proofRevision());
    }

    @Override
    public void settle(Snapshot expected, byte[] updated) {
        var cut = checked(expected);
        cut.items.get(expected.allocation().identity().shuffleId()).inventory = updated.clone();
        int mode = switch (cut.scope.getPhase()) {
            case ACTIVE -> 7;
            case CLEANING -> 4;
            case CLEANED -> 6;
            default -> throw new IllegalStateException("unknown shuffle scope phase");
        };
        MetaShuffleBatches.requireSettlement(expected, updated);
        cut.publish(client, mode, null, Long.MAX_VALUE);
    }

    @Override
    void requireCleanupOwner(ShuffleCustodyState cut, ExecutionOwnerIdentity owner) {
        if (!cut.owner.equals(owner) && owner.getFencingToken() <= cut.owner.getFencingToken()) {
            throw new SecurityException("cleanup requires the original owner or a fenced successor");
        }
        ownership(cut.query, owner);
    }

    @Override
    public void recoverCleanupAccess(String query, ExecutionOwnerIdentity owner, long expiry) {
        var cut = scope(query);
        if (expiry <= cut.now) throw new SecurityException("shuffle cleanup access expired");
        switch (cut.scope.getPhase()) {
            case ACTIVE -> {
                if (cut.owner.equals(owner)) {
                    // The live anchor still authorizes cleanup after admission has
                    // closed. A cleanup ticket cannot extend a sealed data grant.
                    if (ownership(query, owner).sealed()) return;
                    cut.expires = Math.max(cut.expires, expiry);
                    cut.publish(client, 1, owner, expiry);
                } else {
                    requireCleanupOwner(cut, owner);
                }
            }
            // Renewal grants only cleanup access. It never reopens a retired scope,
            // takes over an existing cleaner lease or changes the original receipt.
            case CLEANING, CLEANED -> requireCleanupOwner(cut, owner);
            default -> throw new SecurityException("unknown shuffle cleanup phase");
        }
    }

    @Override
    public void recoverFinalizeAccess(String id, ExecutionOwnerIdentity owner, long expiry) {
        var selected = binding(id);
        if (selected == null) throw new SecurityException("missing shuffle allocation");
        var cut = scope(selected.queryId());
        if (!owner.equals(cut.owner)) {
            if (owner.getFencingToken() <= cut.owner.getFencingToken() || cut.scope.getPhase() != Phase.ACTIVE) {
                throw new SecurityException("shuffle finalization requires a live successor");
            }
            dataLease(cut.query, owner);
            cut.items.values().forEach(item -> item.grants.clear());
            cut.expires = Math.max(expiry, cut.expires);
            var current = cut.items.get(id);
            current.expires = Math.max(expiry, current.expires);
            cut.publish(client, 8, owner, expiry);
            return;
        }
        renewAccess(selected.queryId(), id, owner, expiry);
    }

    @Override
    public void renewAccess(String query, String id, ExecutionOwnerIdentity owner, long expiry) {
        if (id.isEmpty()) {
            recoverCleanupAccess(query, owner, expiry);
            return;
        }
        var cut = scope(query);
        var item = cut.items.get(id);
        if (cut.scope.getPhase() != Phase.ACTIVE) throw new SecurityException("shuffle allocation is not active");
        if (item == null || !cut.owner.equals(owner) || expiry <= cut.now) {
            throw new SecurityException("shuffle allocation unavailable for renewal");
        }
        dataLease(query, owner);
        item.expires = Math.max(item.expires, expiry);
        cut.expires = Math.max(cut.expires, expiry);
        cut.publish(client, 1, owner, expiry);
    }

    @Override
    public long renewTaskAccess(String id, ExecutionOwnerIdentity owner, long expiry, TaskAttemptId attempt,
                                CapabilityOperation operation, boolean coordinatorPeer) {
        var cut = scope(attempt.getQueryOrJobId());
        var selected = binding(id);
        if (selected == null || !owner.equals(attempt.getExecutionOwner()) || cut.scope.getPhase() != Phase.ACTIVE) {
            throw new SecurityException("unavailable shuffle task grant");
        }
        var allocation = allocation(cut, selected);
        var grant = dataLease(cut.query, owner);
        if (grant.recovery() != 0) {
            if (!coordinatorPeer) throw new SecurityException("Recovery cannot renew a bearer grant");
            ShuffleAccessControl.requireConsumerIdentity(attempt);
            return ShuffleRecoveryAccess.load(client, grant.owner())
                    .require(allocation, attempt, operation, cut.now, expiry, false, null);
        }
        if (operation == CapabilityOperation.WRITE) {
            ShuffleAccessControl.requireProducerAttempt(allocation, attempt, -1);
            if (allocation.state() != ShuffleAllocationState.REGISTERED) {
                throw new SecurityException("shuffle writes are already sealed");
            }
        } else if (operation == CapabilityOperation.READ) {
            ShuffleAccessControl.requireConsumerAttempt(allocation, attempt);
        } else {
            throw new SecurityException("not a shuffle task operation");
        }
        if (!coordinatorPeer) cut.requireGrant(id, operation, attempt);
        var item = cut.items.get(id);
        item.grants.merge(ShuffleCustodyState.grant(operation, attempt), expiry, Math::max);
        item.expires = Math.max(item.expires, expiry);
        cut.expires = Math.max(cut.expires, expiry);
        cut.publish(client, 1, owner, expiry);
        return expiry;
    }

    @Override
    public ReadAdmission openRead(String query, ExecutionOwnerIdentity owner, String id, int partition, long start,
                                  ReadRange range, long readUntil, long drain) {
        return open(query, owner, null, id, partition, start, range, readUntil, drain);
    }

    @Override
    public ReadAdmission openTaskRead(TaskAttemptId attempt, String id, int partition, long start,
                                      ReadRange range, long readUntil, long drain) {
        return open(attempt.getQueryOrJobId(), attempt.getExecutionOwner(), attempt, id, partition,
                start, range, readUntil, drain);
    }

    private ReadAdmission open(String query, ExecutionOwnerIdentity owner, TaskAttemptId attempt, String id,
                               int partition, long start, ReadRange range, long readUntil, long drain) {
        var cut = scope(query);
        var selected = binding(id);
        if (drain <= 0 || selected == null || cut.scope.getPhase() != Phase.ACTIVE) {
            throw new SecurityException("shuffle read denied");
        }
        var current = dataLease(query, owner);
        var allocation = allocation(cut, selected);
        long revision = authorizeRead(cut, current, attempt, allocation, readUntil,
                new ShuffleRecoveryAccess.ReadSelection(partition, range));
        var snapshot = new Snapshot(allocation, cut.scope.getRevision(), cut.now, current.expires(),
                cut.items.get(id).inventory, revision);
        var published = batches.published(snapshot, partition);
        if (range != null && (!published.partition().readRanges().contains(range)
                || start < range.startSequence() || start > range.endSequenceExclusive())) {
            throw new IllegalArgumentException("shuffle read does not match a published range");
        }
        if (start < 0 || start - 1 > published.partition().committedLastSequence()) {
            throw new IllegalArgumentException("read exceeds published partition");
        }
        UUID key = UUID.randomUUID();
        long granted = pin(cut, current, attempt, id, readUntil, drain, key, revision);
        reads.put(key, query);
        return new ReadAdmission(published, new ReadPin(key, granted));
    }

    private long authorizeRead(ShuffleCustodyState cut, Lease current, TaskAttemptId task, Allocation allocation,
            long readUntil, ShuffleRecoveryAccess.ReadSelection selection) {
        if (cut.scope.getPhase() != Phase.ACTIVE) throw new SecurityException("Shuffle scope is retiring");
        if (current.recovery() != 0) {
            if (task == null) throw new SecurityException("Recovery reads require an exact issued Worker task");
            var proof = ShuffleRecoveryAccess.load(client, current.owner());
            proof.require(allocation, task, CapabilityOperation.READ, cut.now, readUntil, true, selection);
            return proof.revision();
        }
        if (current.owner().getFencingToken() != cut.owner.getFencingToken()
                || !current.owner().getOwnerId().equals(cut.owner.getOwnerId())
                || !current.owner().getOwnerIncarnation().equals(cut.owner.getOwnerIncarnation())) {
            throw new SecurityException("Shuffle read owner changed");
        }
        if (task != null && readUntil > cut.requireGrant(allocation.identity().shuffleId(),
                CapabilityOperation.READ, task)) {
            throw new SecurityException("Shuffle read exceeds task grant");
        }
        return 0;
    }

    private long pin(ShuffleCustodyState cut, Lease currentLease, TaskAttemptId task, String shuffle,
            long readUntil, long drain, UUID key, long revision) {
        String grant = task == null ? "" : ShuffleCustodyState.grant(CapabilityOperation.READ, task);
        long until = Math.min(Math.min(currentLease.expires(), readUntil),
                Math.addExact(cut.now, ShuffleReadLease.WINDOW_MILLIS));
        Math.addExact(readUntil, drain);
        var current = new ShuffleCustodyState.Pin(shuffle, grant, readUntil, drain);
        var existing = cut.pins.putIfAbsent(key, current);
        if (existing != null && !existing.equals(current)) {
            throw new SecurityException("shuffle pin identity changed");
        }
        cut.publish(client, revision > 0 ? 10 : 1, task == null ? cut.owner : task.getExecutionOwner(),
                until, revision);
        return Math.subtractExact(until, cut.now);
    }

    @Override
    public long grantReadWindow(String query, ExecutionOwnerIdentity owner, UUID id) {
        var cut = scope(query);
        var current = cut.pins.get(id);
        if (current == null) throw new SecurityException("shuffle read pin not found");
        var selected = dataLease(query, owner);
        long proof = authorizeRead(cut, selected, null, null, current.until(), null);
        return pin(cut, selected, null, current.shuffle(), current.until(), current.drain(), id, proof);
    }

    @Override
    public long grantTaskReadWindow(TaskAttemptId consumer, String shuffleId, long readUntil, UUID id) {
        var cut = scope(consumer.getQueryOrJobId());
        var current = cut.pins.get(id);
        if (current == null) throw new SecurityException("Shuffle task read is closed, expired or terminally fenced");
        var selected = dataLease(cut.query, consumer.getExecutionOwner());
        var command = binding(shuffleId);
        if (command == null) throw new SecurityException("Missing Shuffle allocation");
        long proof = authorizeRead(cut, selected, consumer, allocation(cut, command), readUntil, null);
        return pin(cut, selected, consumer, shuffleId, readUntil, current.drain(), id, proof);
    }

    @Override
    public void releaseRead(UUID id) {
        String query = reads.get(id);
        if (query == null) return;
        var cut = scope(query);
        if (cut.pins.remove(id) != null && cut.scope.getPhase() != Phase.CLEANED) {
            cut.publish(client, cut.scope.getPhase() == Phase.ACTIVE ? 7 : 4, null, Long.MAX_VALUE);
        }
        reads.remove(id);
    }

    @Override
    public String beginManifestWrite(Allocation allocation, String key, long recoveryDelay) {
        return batches.beginManifestWrite(allocation, key, recoveryDelay);
    }

    @Override
    public void settleManifestWrite(String reservation, String id, String key) {
        batches.settleManifestWrite(reservation, id, key);
    }

    @Override
    public void settleRejectedManifestWrite(String reservation, String id, String key) {
        batches.settleRejectedManifestWrite(reservation, id, key);
    }

    @Override
    public void settleVisibleManifestWrites(String id, List<ManifestWriteReceipt> receipts) {
        batches.settleVisibleManifestWrites(id, receipts);
    }

    @Override
    public FinalizeResult finalizeShuffle(FinalizeCommand command) {
        return batches.finalizeShuffle(command);
    }

    @Override
    public FinalizeResult observeFinalized(FinalizedObservation request) {
        return batches.observeFinalized(request);
    }

    @Override
    public void close() {
        client.close();
    }
}
