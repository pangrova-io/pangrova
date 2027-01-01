package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionReplaceExpired;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.ExecutionSealShuffle;
import org.pangrova.protocol.meta.v1.ExecutionYieldOwner;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/** Signed single-node Root qualification held for the lifetime of a Shuffle test. */
public record LiveShuffleAuthority(Path certificate, Path clientRoot, Path trustFile, DataOutputStream replies) {
    public static void main(String[] args) throws Exception {
        var replies = new DataOutputStream(System.out);
        System.setOut(System.err);
        var test = new LiveShuffleAuthority(Path.of(args[1]), Path.of(args[2]), Path.of(args[3]), replies);
        RustMetaServerWorkerRegistryWatchInteropTest.qualifyShuffle(Path.of(args[0]), test);
    }

    Path trust(Path root) throws IOException {
        return Files.writeString(trustFile, Files.readString(root) + "\n" + Files.readString(clientRoot));
    }

    void writeDeployment(int port, MetaRoute custody, MetaRoute execution, long enrollment) throws IOException {
        replies.writeInt(port);
        replies.writeUTF(new String(custody.clusterIncarnation(), StandardCharsets.UTF_8));
        replies.writeUTF(new String(custody.groupId(), StandardCharsets.UTF_8));
        writeRoute(custody);
        writeRoute(execution);
        replies.writeLong(enrollment);
        replies.flush();
    }

    void serve(int port, MetaRoute custody, MetaRoute execution, long enrollment, LiveShuffleJournal journal,
            ExecutionOwnerClient owner,
            ExecutionOwnerClient standby)
            throws IOException {
        writeDeployment(port, custody, execution, enrollment);
        var commands = new DataInputStream(System.in);
        while (true) {
            int operation = commands.read();
            if (operation < 0) return;
            var query = commands.readUTF();
            boolean hasScope = false;
            var selected = switch (operation) {
                case 1 -> submit(owner, query, ExecutionOwnerMutationRequest.newBuilder()
                        .setAcquireFresh(ExecutionAcquireFresh.newBuilder().setLeaseMillis(commands.readLong())));
                case 2 -> current(owner, query);
                case 6 -> {
                    journal.start(query);
                    yield current(owner, query);
                }
                case 7 -> {
                    var active = current(standby, query);
                    int length = commands.readInt();
                    if (length < 1 || length > 262_144) throw new IOException("Invalid Shuffle intent fixture size");
                    journal.reserve(active, commands.readNBytes(length));
                    yield active;
                }
                case 8 -> {
                    var active = current(owner, query);
                    var prior = expected(active);
                    if (commands.readLong() != prior.getFencingToken()) throw new IOException("Wrong Shuffle seal owner");
                    var receipt = confirmed(owner, query, ExecutionOwnerMutationRequest.newBuilder()
                            .setSealShuffle(ExecutionSealShuffle.newBuilder().setExpected(prior)));
                    var after = current(owner, query);
                    if (!receipt.hasShuffleSealed() || !receipt.getShuffleSealed().hasHasScope()
                            || !after.getAnchor().equals(active.getAnchor())
                            || after.getVersion() != Math.addExact(active.getVersion(), 1)) {
                        throw new IOException("Unconfirmed terminal Shuffle seal");
                    }
                    hasScope = receipt.getShuffleSealed().getHasScope();
                    yield after;
                }
                case 3 -> {
                    var active = current(owner, query);
                    var anchor = active.getAnchor();
                    var expected = ExecutionExpectedOwner.newBuilder().setOwnerId(anchor.getOwnerId())
                            .setOwnerIncarnation(anchor.getOwnerIncarnation()).setFencingToken(commands.readLong())
                            .setVersion(active.getVersion());
                    yield submit(owner, query, ExecutionOwnerMutationRequest.newBuilder()
                            .setRetireOwner(ExecutionRetireOwner.newBuilder().setExpected(expected)));
                }
                case 4, 5 -> {
                    long lease = commands.readLong();
                    var active = current(owner, query);
                    var expiry = active.getAnchor().getExpiresAt();
                    if (Instant.ofEpochSecond(expiry.getEpochSecond(), expiry.getNano()).isAfter(Instant.now())) {
                        active = submit(owner, query, ExecutionOwnerMutationRequest.newBuilder()
                                .setYieldOwner(ExecutionYieldOwner.newBuilder().setExpected(expected(active))));
                    }
                    if (operation == 4) yield active;
                    yield submit(standby, query, ExecutionOwnerMutationRequest.newBuilder().setReplaceExpired(
                            ExecutionReplaceExpired.newBuilder().setExpected(expected(active)).setLeaseMillis(lease)));
                }
                default -> throw new IOException("Unrecognized Shuffle ownership operation");
            };
            if (selected.getRetired() != (operation == 3)) throw new IOException("Unexpected retirement status");
            replies.writeUTF(selected.getAnchor().getOwnerId());
            replies.writeUTF(selected.getAnchor().getOwnerIncarnation());
            replies.writeLong(selected.getAnchor().getFencingToken());
            if (operation == 8) replies.writeBoolean(hasScope);
            replies.flush();
        }
    }

    private void writeRoute(MetaRoute route) throws IOException {
        replies.writeLong(route.ownerEpoch());
        replies.writeLong(route.directoryRevision());
        replies.writeLong(route.authorityEpoch());
    }

    private static ExecutionExpectedOwner expected(PersistedExecutionOwnership active) {
        var value = active.getAnchor();
        return ExecutionExpectedOwner.newBuilder().setOwnerId(value.getOwnerId())
                .setOwnerIncarnation(value.getOwnerIncarnation()).setFencingToken(value.getFencingToken())
                .setVersion(active.getVersion()).build();
    }

    private static PersistedExecutionOwnership current(ExecutionOwnerClient client, String query) throws IOException {
        var selected = client.read(query, deadline()).getObservation();
        if (!selected.hasOwner()) throw new IOException("Missing selected Shuffle owner");
        return selected.getOwner();
    }

    private static PersistedExecutionOwnership submit(ExecutionOwnerClient client, String query,
            ExecutionOwnerMutationRequest.Builder mutation) throws IOException {
        var receipt = confirmed(client, query, mutation);
        if (!receipt.hasAnchor() || !receipt.getAnchor().equals(current(client, query))) {
            throw new IOException("Shuffle execution owner not confirmed");
        }
        return receipt.getAnchor();
    }

    private static ExecutionOwnerMutationReceipt confirmed(ExecutionOwnerClient client, String query,
            ExecutionOwnerMutationRequest.Builder mutation) throws IOException {
        var request = mutation.setExecutionId(query)
                .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString())).build();
        var operation = client.begin(request, deadline());
        var result = operation.submit();
        if (!result.hasReceipt()
                || !result.getReceipt().equals(client.resolve(operation.original(), deadline()).getReceipt())) {
            throw new IOException("Shuffle execution receipt not confirmed " + result.getRejected().getReason());
        }
        return result.getReceipt();
    }

    private static Instant deadline() {
        return Instant.now().plusSeconds(10).truncatedTo(ChronoUnit.MICROS);
    }
}
