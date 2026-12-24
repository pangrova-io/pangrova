package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Exact typed Rust execution_owner_model stable intent bytes, not protobuf serialization. */
final class ExecutionOwnerIntentCodec {
    private static final byte[] DOMAIN =
            "PANGROVA-META-EXECUTION-OWNER-INTENT-V1\0".getBytes(StandardCharsets.US_ASCII);
    private static final int MAX_EXECUTION_CHARS = 128;
    private static final int MAX_EXECUTION_BYTES = 512;
    private static final int MAX_INCARNATION_CHARS = 64;
    private static final int MAX_INCARNATION_BYTES = 256;
    private static final int NANOS_PER_MICRO = 1_000;
    private static final String RESERVED_EXECUTION = "system/root-recovery/v1";

    private ExecutionOwnerIntentCodec() {}

    static ByteString digest(ExecutionOwnerMutationRequest request) {
        WorkerRegistryIntentCodec.requireOpaque(request.getOperationId());
        require(request.hasOwner() && request.hasAbsoluteDeadline(), "Missing exact execution owner intent");
        CoordinatorMembershipIntentCodec.requireFence(request.getOwner());
        var time = CurrentAnchorReplyCodec.decodeInstant(request.getAbsoluteDeadline());
        requireMicros(time);
        boolean bulk = request.hasRenewOwned() || request.hasYieldOwned() || request.hasClaimExpired();
        if (bulk) require(request.getExecutionId().isEmpty(), "Bulk operation has no individual execution identity");
        else requireExecution(request.getExecutionId());
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            out.write(DOMAIN);
            frame(out, request.getOperationId().toByteArray());
            frame(out, request.getExecutionId().getBytes(StandardCharsets.UTF_8));
            fence(out, request.getOwner());
            out.writeLong(time.getEpochSecond());
            out.writeInt(time.getNano());
            switch (request.getActionCase()) {
                case ACQUIRE_FRESH -> {
                    out.writeByte(1);
                    require(request.getAcquireFresh().hasLeaseMillis()
                            && request.getAcquireFresh().getLeaseMillis() > 0, "Invalid execution lease");
                    out.writeLong(request.getAcquireFresh().getLeaseMillis());
                }
                case REPLACE_EXPIRED -> {
                    out.writeByte(2);
                    require(request.getReplaceExpired().hasExpected()
                            && request.getReplaceExpired().hasLeaseMillis()
                            && request.getReplaceExpired().getLeaseMillis() > 0, "Invalid replacement intent");
                    expected(out, request.getReplaceExpired().getExpected());
                    out.writeLong(request.getReplaceExpired().getLeaseMillis());
                }
                case YIELD_OWNER -> {
                    out.writeByte(3);
                    require(request.getYieldOwner().hasExpected(), "Missing exact owner to yield");
                    expected(out, request.getYieldOwner().getExpected());
                }
                case RENEW_OWNED -> {
                    out.writeByte(4);
                    require(request.getRenewOwned().hasLeaseMillis()
                            && request.getRenewOwned().getLeaseMillis() > 0, "Invalid bulk lease");
                    out.writeLong(request.getRenewOwned().getLeaseMillis());
                }
                case YIELD_OWNED -> out.writeByte(5);
                case CLAIM_EXPIRED -> {
                    var claim = request.getClaimExpired();
                    require(claim.hasLeaseMillis() && claim.getLeaseMillis() > 0
                            && claim.hasMaxBatch() && claim.getMaxBatch() != 0, "Invalid bounded expired claim");
                    out.writeByte(6);
                    out.writeLong(claim.getLeaseMillis());
                    out.writeInt(claim.getMaxBatch());
                }
                default -> throw new IllegalArgumentException("Missing execution owner action");
            }
            return WorkerRegistryIntentCodec.sha256(ByteString.copyFrom(buffer.toByteArray()));
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    static void requireExecution(String execution) {
        text(execution, MAX_EXECUTION_CHARS, MAX_EXECUTION_BYTES);
        require(!RESERVED_EXECUTION.equals(execution), "Dedicated root recovery execution is not ordinary ownership");
    }

    static void requireIdentity(String owner, String incarnation) {
        text(owner, MAX_EXECUTION_CHARS, MAX_EXECUTION_BYTES);
        text(incarnation, MAX_INCARNATION_CHARS, MAX_INCARNATION_BYTES);
    }

    static void requireMicros(Instant time) {
        require(time.getNano() % NANOS_PER_MICRO == 0, "Noncanonical exact execution time");
    }

    private static void fence(DataOutputStream out, CoordinatorProcessFence value) throws IOException {
        frame(out, text(value.getIdentity().getCoordinatorId(), MAX_EXECUTION_CHARS, MAX_EXECUTION_BYTES));
        frame(out, text(value.getIdentity().getIncarnation(), MAX_INCARNATION_CHARS, MAX_INCARNATION_BYTES));
        out.writeLong(value.getGeneration());
        out.writeLong(value.getToken());
    }

    private static void expected(DataOutputStream out, ExecutionExpectedOwner old) throws IOException {
        require(old.hasFencingToken() && old.getFencingToken() > 0 && old.hasVersion() && old.getVersion() > 0,
                "Missing exact predecessor token or version");
        frame(out, text(old.getOwnerId(), MAX_EXECUTION_CHARS, MAX_EXECUTION_BYTES));
        frame(out, text(old.getOwnerIncarnation(), MAX_INCARNATION_CHARS, MAX_INCARNATION_BYTES));
        out.writeLong(old.getFencingToken());
        out.writeLong(old.getVersion());
    }

    private static byte[] text(String value, int chars, int maximumBytes) {
        require(!value.isBlank() && value.indexOf(0) < 0 && value.codePointCount(0, value.length()) <= chars
                && StandardCharsets.UTF_8.newEncoder().canEncode(value), "Invalid exact execution identity");
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        require(bytes.length <= maximumBytes, "Execution identity exceeds canonical bound");
        return bytes;
    }

    private static void frame(DataOutputStream out, byte[] value) throws IOException {
        out.writeShort(value.length);
        out.write(value);
    }
}
