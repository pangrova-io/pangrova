package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.CompactionPageClient.Key;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.catalog.LanceCompactionFinalAssignment;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Target;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.Optional;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;
import static org.pangrova.protocol.catalog.enums.LanceFinalizationRole.OBSERVER;
import static org.pangrova.protocol.catalog.enums.LanceFinalizationRole.PRODUCER;

/** Exact original records of one Lance rewrite, under the admitted maintenance run. */
@Internal
public final class LanceCompactionJournal {
    private static final int TAG = 12;
    private static final int MAX_EVIDENCE = 48 * 1024;
    private static final int MAX_RETENTION_BYTES = SourceExactClosureAuthority.MAX_SELECTED_MEMBERS / Byte.SIZE;
    private static final String ERROR = "Invalid original Lance finalization record";
    private final CompactionPageClient pages;
    private final Key key;

    LanceCompactionJournal(CompactionPageClient pages, Key key) {
        if (key.ordinal() != 0) throw invalid(ERROR);
        this.pages = pages;
        this.key = key;
    }

    public record Call(DdlOwner owner, Instant deadline, MetaCallDeadline workflow) {}

    public record Reservation(String admission, String settled, String intent, Instant started) {}

    public record Closure(ByteString retained, String membership) {
        public Closure {
            if (retained.size() > MAX_RETENTION_BYTES || !retained.isEmpty() && retained.byteAt(retained.size() - 1) == 0) {
                throw invalid(ERROR);
            }
            digestBytes(membership);
        }
    }

    public record Join(String digest, String report, ByteString evidence, Optional<Closure> closure) {
        public Join {
            digestBytes(digest);
            digestBytes(report);
            if (evidence.isEmpty() || evidence.size() > MAX_EVIDENCE) throw invalid(ERROR);
        }
    }

    public record Role(LanceCompactionFinalAssignment assignment, LanceCompactionFinalCommand command,
                       Optional<Join> joined) {
        public Role {
            if (assignment.producer().indexedContributor() != null
                    || joined.isPresent() && joined.get().closure().isPresent() != (command.role() == OBSERVER)) {
                throw invalid(ERROR);
            }
        }

        public LanceCompactionFinalWorkerLease lease() {
            return command.role() == PRODUCER ? assignment.producer() : assignment.observer();
        }

        public URI endpoint() {
            return command.role() == PRODUCER ? assignment.producerEndpoint() : assignment.observerEndpoint();
        }

        String seal() {
            return Sha256Digests.sha256Hex(command.seal(lease()).toByteArray());
        }
    }

    public record Adoption(String intent, String payload, long rows, String observation, Closure closure,
                           long inputs, long outputs, String versionAfter) {}

    public void reserve(Call call, Reservation original) {
        var body = frame(0, out -> {
            out.write(digestBytes(original.admission()));
            out.write(digestBytes(original.settled()));
            out.write(digestBytes(original.intent()));
            timestamp(out, original.started());
        });
        var prior = read(call, 0);
        if (prior.isPresent()) {
            if (!prior.get().equals(ByteString.copyFrom(body))) throw invalid(ERROR);
            return;
        }
        record(call, 0, body);
    }

    /** This is a lookup only. An issued but unjoined row cannot grant a new physical invocation. */
    public Optional<Role> role(Call call, String intent, LanceFinalizationRole role) {
        int part = LanceCompactionFinalCommand.pageIndex(role);
        return read(call, part).map(value -> {
            try (var input = new DataInputStream(value.newInput())) {
                CompactionPageCodec.requireKey(input, TAG, key);
                if (input.readUnsignedByte() != part) throw invalid(ERROR);
                var producer = target(input);
                var observer = target(input);
                var active = call.owner().anchor();
                var owner = new ExecutionAnchor(key.run().toString(), active.ownerId(), active.ownerIncarnation(),
                        active.fencingToken(), timestamp(input), timestamp(input));
                long epoch = input.readLong();
                long deadline = input.readLong();
                long writeBytes = input.readLong();
                long readBytes = input.readLong();
                long memory = input.readLong();
                var leases = new LanceCompactionFinalAssignment(
                        new LanceCompactionFinalWorkerLease(owner, epoch, deadline, producer.target(),
                                observer.target(), PRODUCER, writeBytes, memory), producer.endpoint(),
                        new LanceCompactionFinalWorkerLease(owner, epoch, deadline, producer.target(),
                                observer.target(), OBSERVER, readBytes, memory), observer.endpoint());
                leases.requireOwner(active);
                var command = new LanceCompactionFinalCommand(1, role, key.run(), intent,
                        CompactionPageCodec.text(input), CompactionPageCodec.digest(input));
                String seal = CompactionPageCodec.digest(input);
                var joined = switch (input.readUnsignedByte()) {
                    case 1 -> Optional.<Join>empty();
                    case 2 -> Optional.of(new Join(CompactionPageCodec.digest(input),
                            CompactionPageCodec.digest(input), bytes(input, MAX_EVIDENCE),
                            role == OBSERVER ? Optional.of(new Closure(bytes(input, MAX_RETENTION_BYTES),
                                    CompactionPageCodec.digest(input))) : Optional.empty()));
                    default -> throw invalid(ERROR);
                };
                var result = new Role(leases, command, joined);
                if (input.read() != -1 || !seal.equals(result.seal()) || !value.equals(ByteString.copyFrom(wire(result)))) {
                    throw invalid(ERROR);
                }
                return result;
            } catch (IOException malformed) {
                throw invalid(ERROR);
            }
        });
    }

    public void issue(Call call, Role original) {
        if (original.joined().isPresent()) throw invalid(ERROR);
        original.assignment().requireOwner(call.owner().anchor());
        pages.commit(call.owner(), key, wire(original), true, call.deadline(), call.workflow());
    }

    public void join(Call call, Role original) {
        if (original.joined().isEmpty()) throw invalid(ERROR);
        original.assignment().requireOwner(call.owner().anchor());
        record(call, LanceCompactionFinalCommand.pageIndex(original.command().role()), wire(original));
    }

    public void adopt(Call call, Adoption original) {
        var body = frame(3, out -> {
            out.write(digestBytes(original.intent()));
            out.write(digestBytes(original.payload()));
            out.writeLong(original.rows());
            out.write(digestBytes(original.observation()));
            closure(out, original.closure());
            out.writeLong(original.inputs());
            out.writeLong(original.outputs());
            text(out, original.versionAfter(), 1024);
        });
        record(call, 3, body);
    }

    /** A matching retained record can prove a completed write but can never permit a Worker invocation. */
    private void record(Call call, int part, byte[] original) {
        try {
            pages.commit(call.owner(), key, original, call.deadline(), call.workflow());
        } catch (StatusRuntimeException uncertain) {
            if (!SourceAuthorityChecks.unknownAck(uncertain.getStatus().getCode())) throw uncertain;
            try {
                if (read(call, part).filter(ByteString.copyFrom(original)::equals).isPresent()) return;
            } catch (RuntimeException failure) {
                uncertain.addSuppressed(failure);
            }
            throw uncertain;
        }
    }

    private Optional<ByteString> read(Call call, int part) {
        if (!call.owner().anchor().executionId().equals(key.run().toString())) throw invalid(ERROR);
        return pages.lance(key, part, call.deadline(), call.workflow());
    }

    private byte[] frame(int part, SourceCatalogIntentCodec.Writer writer) {
        return encode(out -> {
            out.writeByte(TAG);
            CompactionPageCodec.writeKey(out, key);
            out.writeByte(part);
            writer.write(out);
        });
    }

    private byte[] wire(Role role) {
        var assignment = role.assignment();
        var producer = assignment.producer();
        var command = role.command();
        if (!key.run().equals(command.run())) throw invalid(ERROR);
        return frame(LanceCompactionFinalCommand.pageIndex(command.role()), out -> {
            target(out, producer.target(), assignment.producerEndpoint());
            target(out, assignment.observer().target(), assignment.observerEndpoint());
            timestamp(out, producer.owner().acquiredAt());
            timestamp(out, producer.owner().expiresAt());
            out.writeLong(producer.controlEpoch());
            out.writeLong(producer.deadlineEpochMs());
            out.writeLong(producer.readBytes());
            out.writeLong(assignment.observer().readBytes());
            out.writeLong(producer.memoryBytes());
            text(out, command.invocationId(), 32);
            out.write(digestBytes(command.requestSha256()));
            out.write(digestBytes(role.seal()));
            out.writeByte(role.joined().isPresent() ? 2 : 1);
            if (role.joined().isPresent()) {
                var join = role.joined().get();
                out.write(digestBytes(join.digest()));
                out.write(digestBytes(join.report()));
                out.writeShort(join.evidence().size());
                join.evidence().writeTo(out);
                if (join.closure().isPresent()) closure(out, join.closure().get());
            }
        });
    }

    private static void closure(DataOutputStream out, Closure value) throws IOException {
        out.writeShort(value.retained().size());
        value.retained().writeTo(out);
        out.write(digestBytes(value.membership()));
    }

    private record Peer(Target target, URI endpoint) {}

    private static Peer target(DataInputStream input) throws IOException {
        var target = new Target(CompactionPageCodec.text(input), new WorkerExecutionIdentity(
                CompactionPageCodec.text(input), CompactionPageCodec.text(input)));
        return new Peer(target, URI.create(CompactionPageCodec.text(input)));
    }

    private static void target(DataOutputStream out, Target target, URI endpoint) throws IOException {
        text(out, target.workerId(), 1024);
        text(out, target.identity().admissionDomainId(), 1024);
        text(out, target.identity().incarnationId(), 1024);
        text(out, endpoint.toString(), 1024);
    }

    private static ByteString bytes(DataInputStream input, int max) throws IOException {
        int size = input.readUnsignedShort();
        if (size > max) throw invalid(ERROR);
        var bytes = input.readNBytes(size);
        if (bytes.length != size) throw invalid(ERROR);
        return ByteString.copyFrom(bytes);
    }

    private static void timestamp(DataOutputStream out, Instant value) throws IOException {
        out.writeLong(value.getEpochSecond());
        out.writeInt(value.getNano());
    }

    private static Instant timestamp(DataInputStream input) throws IOException {
        return Instant.ofEpochSecond(input.readLong(), input.readInt());
    }
}
