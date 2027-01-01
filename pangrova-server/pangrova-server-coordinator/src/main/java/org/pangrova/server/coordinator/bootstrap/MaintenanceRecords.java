package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.table.api.enums.ExecutionState;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

/** Explicit enum positions keep wire tags independent of Java declaration order. */
final class MaintenanceRecords {
    private static final int MAX_TEXT = 8192;
    private static final int MAX_FIELDS = 128;
    private static final UUID NONE = new UUID(0, 0);
    private static final List<MaintenanceOperation> OPERATIONS = List.of(MaintenanceOperation.COMPACT,
            MaintenanceOperation.OPTIMIZE, MaintenanceOperation.RECLUSTER, MaintenanceOperation.VACUUM,
            MaintenanceOperation.EXPIRE_SNAPSHOTS, MaintenanceOperation.REWRITE_MANIFESTS,
            MaintenanceOperation.REMOVE_ORPHAN_FILES);
    private static final List<MaintenanceRunState> STATES = List.of(MaintenanceRunState.RUNNING,
            MaintenanceRunState.SUCCEEDED, MaintenanceRunState.FAILED, MaintenanceRunState.SKIPPED);

    private MaintenanceRecords() {}

    record Run(TableMaintenanceRun admission, TableMaintenanceRun value, Optional<UUID> previous) {}

    record Summary(Optional<UUID> last, Optional<UUID> worker, Optional<UUID> pending,
            Map<MaintenanceOperation, UUID> operations, Map<MaintenanceOperation, Instant> terminal) {}

    @FunctionalInterface
    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    @FunctionalInterface
    private interface Reader<T> {
        T read(DataInputStream in) throws IOException;
    }

    private static byte[] write(Writer writer) {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            writer.write(out);
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
        return buffer.toByteArray();
    }

    private static <T> T read(ByteString bytes, int expected, UUID key, Reader<T> reader) {
        try (var in = new DataInputStream(bytes.newInput())) {
            if (in.readUnsignedByte() != expected || !id(in).equals(key)) {
                throw new IllegalStateException("Foreign maintenance record");
            }
            var result = reader.read(in);
            if (in.read() >= 0) throw new IllegalStateException("Trailing maintenance bytes");
            return result;
        } catch (IOException malformed) {
            throw new IllegalStateException("Malformed maintenance record", malformed);
        }
    }

    static byte[] create(TableMaintenanceRun run) {
        if (run.state() != MaintenanceRunState.RUNNING) throw new IllegalArgumentException("Non-running admission");
        return write(out -> {
            out.writeByte(2);
            admission(out, run);
        });
    }

    private static void admission(DataOutputStream out, TableMaintenanceRun run) throws IOException {
        id(out, run.runId());
        id(out, run.tableId());
        out.writeByte(OPERATIONS.indexOf(run.operation()));
        out.writeLong(ChronoUnit.MICROS.between(Instant.EPOCH, run.startedAt()));
        text(out, run.actor());
        text(out, run.mode());
        text(out, run.versionBefore());
        fields(out, run.details());
    }

    static byte[] finish(MaintenanceRunTransition transition, java.util.OptionalLong recovery) {
        var after = transition.terminal();
        return write(out -> {
            out.writeByte(recovery.isPresent() ? 5 : 3);
            id(out, after.runId());
            out.write(Sha256Digests.sha256().digest(write(body -> admission(body, transition.expected()))));
            out.writeByte(STATES.indexOf(after.state()));
            out.writeLong(ChronoUnit.MICROS.between(Instant.EPOCH, after.finishedAt()));
            text(out, after.versionAfter());
            fields(out, after.details());
            if (recovery.isPresent()) out.writeLong(recovery.getAsLong());
        });
    }

    static Run run(ByteString bytes, UUID run) {
        return read(bytes, 1, run, in -> readRun(in, run));
    }

    static WorkerCompactionStatus workerStatus(ByteString bytes, UUID run) {
        return read(bytes, 1, run, in -> {
            var original = readRun(in, run).value();
            var execution = switch (in.readUnsignedByte()) {
                case 1 -> ExecutionState.ORIGINAL_ACTIVE;
                case 2 -> ExecutionState.RECOVERY_ACTIVE;
                case 3 -> ExecutionState.EXPIRED;
                case 4 -> ExecutionState.RETIRED;
                default -> throw new IllegalStateException("Unknown compaction execution state");
            };
            boolean live = flag(in);
            Optional<WorkerCompactionStatus.Page> page = flag(in)
                    ? Optional.of(new WorkerCompactionStatus.Page(in.readLong(), in.readLong(), in.readLong(),
                            in.readLong(), in.readLong(), flag(in))) : Optional.empty();
            var observation = new WorkerCompactionStatus.Observation(execution, Optional.of(live), page);
            return new WorkerCompactionStatus(original, Optional.of(observation));
        });
    }

    private static boolean flag(DataInputStream in) throws IOException {
        return switch (in.readUnsignedByte()) {
            case 0 -> false;
            case 1 -> true;
            default -> throw new IllegalStateException("Invalid maintenance flag");
        };
    }

    private static Run readRun(DataInputStream in, UUID run) throws IOException {
        var table = id(in);
        var operation = OPERATIONS.get(in.readUnsignedByte());
        var started = instant(in.readLong());
        var actor = text(in);
        var mode = text(in);
        var version = text(in);
        var original = new TableMaintenanceRun(run, table, operation, mode, MaintenanceRunState.RUNNING,
                version, "", fields(in), actor, started, null);
        var previous = pointer(in);
        int present = in.readUnsignedByte();
        if (present == 0) return new Run(original, original, previous);
        if (present != 1) throw new IllegalStateException("Unknown maintenance terminal");
        var state = STATES.get(in.readUnsignedByte());
        var finished = instant(in.readLong());
        var after = text(in);
        var details = fields(in);
        if (!details.entrySet().containsAll(original.details().entrySet()) || finished.isBefore(started)) {
            throw new IllegalStateException("Maintenance admission evidence changed");
        }
        return new Run(original, original.finished(state, after, details, finished), previous);
    }

    static Summary summary(ByteString bytes, UUID table) {
        return read(bytes, 3, table, in -> {
            var last = pointer(in);
            var worker = pointer(in);
            var pending = pointer(in);
            var indexes = new EnumMap<MaintenanceOperation, UUID>(MaintenanceOperation.class);
            var times = new EnumMap<MaintenanceOperation, Instant>(MaintenanceOperation.class);
            for (var op : OPERATIONS) pointer(in).ifPresent(id -> indexes.put(op, id));
            for (var op : OPERATIONS) {
                long value = in.readLong();
                if (value != 0) times.put(op, instant(value));
            }
            return new Summary(last, worker, pending, Map.copyOf(indexes), Map.copyOf(times));
        });
    }

    static byte[] save(TableMaintenancePolicy policy) {
        return write(out -> {
            out.writeByte(1);
            id(out, policy.tableId());
            int mask = 0;
            for (var op : policy.enabledOperations()) mask |= 1 << OPERATIONS.indexOf(op);
            out.writeByte(mask);
            out.writeLong(policy.retainLast());
            out.writeLong(policy.orphanFileAge().toNanos() / 1000);
            out.writeLong(policy.snapshotRetention().toNanos() / 1000);
            out.writeBoolean(policy.requireStableExternalVersion());
            text(out, policy.updatedBy());
            out.writeLong(ChronoUnit.MICROS.between(Instant.EPOCH, policy.updatedAt()));
        });
    }

    static TableMaintenancePolicy policy(ByteString bytes, UUID table) {
        return read(bytes, 2, table, in -> {
            int mask = in.readUnsignedByte();
            if (mask >= 1 << OPERATIONS.size()) throw new IllegalStateException("Unknown maintenance operation");
            var enabled = EnumSet.noneOf(MaintenanceOperation.class);
            for (int i = 0; i < OPERATIONS.size(); i++) {
                if ((mask & (1 << i)) != 0) enabled.add(OPERATIONS.get(i));
            }
            return new TableMaintenancePolicy(table, enabled, Math.toIntExact(in.readLong()),
                    Duration.of(in.readLong(), ChronoUnit.MICROS), Duration.of(in.readLong(), ChronoUnit.MICROS),
                    in.readBoolean(), text(in), instant(in.readLong()));
        });
    }

    private static Instant instant(long micros) {
        if (micros <= 0) throw new IllegalStateException("Invalid maintenance time");
        return Instant.EPOCH.plus(micros, ChronoUnit.MICROS);
    }

    private static UUID id(DataInputStream in) throws IOException {
        return new UUID(in.readLong(), in.readLong());
    }

    private static void id(DataOutputStream out, UUID id) throws IOException {
        if (NONE.equals(id)) throw new IllegalArgumentException("Empty maintenance identity");
        out.writeLong(id.getMostSignificantBits());
        out.writeLong(id.getLeastSignificantBits());
    }

    private static Optional<UUID> pointer(DataInputStream in) throws IOException {
        return Optional.of(id(in)).filter(value -> !NONE.equals(value));
    }

    private static void fields(DataOutputStream out, Map<String, String> fields) throws IOException {
        if (fields.size() > MAX_FIELDS) throw new IllegalArgumentException("Too many maintenance details");
        out.writeByte(fields.size());
        for (var entry : new TreeMap<>(fields).entrySet()) {
            if (entry.getKey().isEmpty() || !StandardCharsets.US_ASCII.newEncoder().canEncode(entry.getKey())) {
                throw new IllegalArgumentException("Invalid maintenance detail key");
            }
            text(out, entry.getKey());
            text(out, entry.getValue());
        }
    }

    private static Map<String, String> fields(DataInputStream in) throws IOException {
        int count = in.readUnsignedByte();
        if (count > MAX_FIELDS) throw new IllegalStateException("Too many maintenance details");
        var result = new LinkedHashMap<String, String>();
        String previous = "";
        for (int i = 0; i < count; i++) {
            String key = text(in);
            if (previous.compareTo(key) >= 0) throw new IllegalStateException("Unordered maintenance details");
            result.put(key, text(in));
            previous = key;
        }
        return Map.copyOf(result);
    }

    private static String text(DataInputStream in) throws IOException {
        int size = in.readUnsignedShort();
        if (size > MAX_TEXT) throw new IllegalStateException("Oversized maintenance text");
        var bytes = new byte[size];
        in.readFully(bytes);
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
    }

    private static void text(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_TEXT || value.indexOf(0) >= 0
                || !new String(bytes, StandardCharsets.UTF_8).equals(value)) {
            throw new IllegalArgumentException("Invalid maintenance text");
        }
        out.writeShort(bytes.length);
        out.write(bytes);
    }
}
