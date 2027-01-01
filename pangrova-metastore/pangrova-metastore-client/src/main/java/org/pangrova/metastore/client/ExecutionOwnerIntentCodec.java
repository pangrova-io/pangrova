package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionTenantPermit;
import org.pangrova.protocol.meta.v1.LeadershipPurpose;
import org.pangrova.protocol.meta.v1.TableMaintenanceTarget;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Exact typed Rust execution_owner_model stable intent bytes, not protobuf serialization. */
final class ExecutionOwnerIntentCodec {
    private static final byte[] DOMAIN =
            "PANGROVA-META-EXECUTION-OWNER-INTENT-V1\0".getBytes(StandardCharsets.US_ASCII);
    private static final int NANOS_PER_MICRO = 1_000;
    private static final int MAX_TENANT_BYTES = 128;
    private static final int UUID_TEXT_LENGTH = 36;

    // Canonical intent discriminators, independent of protobuf field numbers.
    private static final int MAINTENANCE_ACQUIRE = 11;
    private static final int MAINTENANCE_RENEW = 12;
    private static final int MAINTENANCE_RELEASE = 13;
    private static final int ACQUIRE_QUALITY_READ = 15;
    private static final int RECOVER_WORK = 22;
    private static final int SEAL_SHUFFLE = 23;

    private ExecutionOwnerIntentCodec() {}

    static ByteString digest(ExecutionOwnerMutationRequest request) {
        WorkerRegistryIntentCodec.requireOpaque(request.getOperationId());
        require(request.hasOwner() && request.hasAbsoluteDeadline(), "Missing exact execution owner intent");
        var time = MetaWireCodec.decodeInstant(request.getAbsoluteDeadline());
        requireMicros(time);
        boolean bulk = request.hasRenewOwned() || request.hasYieldOwned() || request.hasClaimExpired()
                || leadership(request) || request.hasCloseExpiredScheduledQuality();
        if (bulk) require(request.getExecutionId().isEmpty(), "Bulk operation has no individual execution identity");
        else AnchorIdentity.requireOrdinaryExecution(request.getExecutionId());
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            out.write(DOMAIN);
            frame(out, request.getOperationId().toByteArray());
            frame(out, request.getExecutionId().getBytes(StandardCharsets.UTF_8));
            CoordinatorMembershipIntentCodec.fence(out, request.getOwner());
            out.writeLong(time.getEpochSecond());
            out.writeInt(time.getNano());
            switch (request.getActionCase()) {
                case CLOSE_EXPIRED_SCHEDULED_QUALITY -> ScheduledQualityRecoveryCodec.encode(out, request);
                case ACQUIRE_LEADERSHIP, RENEW_LEADERSHIP, RELEASE_LEADERSHIP -> leadership(out, request);
                case ACQUIRE_QUALITY_READ -> qualityRead(out, request);
                case ACQUIRE_FRESH -> {
                    var acquire = request.getAcquireFresh();
                    require(acquire.hasLeaseMillis() && acquire.getLeaseMillis() > 0, "Invalid execution lease");
                    out.writeByte(acquire.hasTenantPermit() ? 7 : 1);
                    out.writeLong(acquire.getLeaseMillis());
                    if (acquire.hasTenantPermit()) tenantPermit(out, acquire.getTenantPermit());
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
                case RETIRE_OWNER -> {
                    out.writeByte(8);
                    require(request.getRetireOwner().hasExpected(), "Missing exact owner to retire");
                    expected(out, request.getRetireOwner().getExpected());
                }
                case SEAL_SHUFFLE -> {
                    var seal = request.getSealShuffle();
                    require(seal.hasExpected(), "Missing exact owner for Shuffle cleanup");
                    requireSameProcess(request, seal.getExpected());
                    out.writeByte(SEAL_SHUFFLE);
                    expected(out, seal.getExpected());
                }
                case RECOVER_COORDINATOR_WORK -> recover(out, request);
                case RESERVE_COORDINATOR_WORK, EXIT_COORDINATOR_WORK -> coordinatorWork(out, request);
                default -> throw new IllegalArgumentException("Missing execution owner action");
            }
            return WorkerRegistryIntentCodec.sha256(ByteString.copyFrom(buffer.toByteArray()));
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    static void requireQualityParent(String executionId, String parent, long token) {
        AnchorIdentity.requireOrdinaryExecution(parent);
        require(!executionId.equals(parent) && token > 0, "Invalid original quality parent");
    }

    private static void qualityRead(DataOutputStream out, ExecutionOwnerMutationRequest request) throws IOException {
        var read = request.getAcquireQualityRead();
        requireQualityParent(request.getExecutionId(), read.getParentExecutionId(), read.getParentFencingToken());
        require(read.getLeaseMillis() > 0, "Invalid quality read lease");
        out.writeByte(ACQUIRE_QUALITY_READ);
        frame(out, read.getParentExecutionId().getBytes(StandardCharsets.UTF_8));
        out.writeLong(read.getParentFencingToken());
        frame(out, tenantIdBytes(read.getTenantId()));
        out.writeLong(read.getLeaseMillis());
    }

    static boolean leadership(ExecutionOwnerMutationRequest request) {
        return request.hasAcquireLeadership() || request.hasRenewLeadership() || request.hasReleaseLeadership();
    }

    static LeadershipPurpose purpose(ExecutionOwnerMutationRequest request) {
        var purpose = switch (request.getActionCase()) {
            case ACQUIRE_LEADERSHIP -> request.getAcquireLeadership().getPurpose();
            case RENEW_LEADERSHIP -> request.getRenewLeadership().getPurpose();
            case RELEASE_LEADERSHIP -> request.getReleaseLeadership().getPurpose();
            default -> throw new IllegalArgumentException("Expected a leadership request");
        };
        requirePurpose(purpose);
        return purpose;
    }

    static void requirePurpose(LeadershipPurpose purpose) {
        require(purpose == LeadershipPurpose.MAINTENANCE_CONTROL || purpose == LeadershipPurpose.COORDINATOR_LEADER
                || purpose == LeadershipPurpose.TABLE_MAINTENANCE,
                "Missing or unknown leadership purpose");
    }

    static TableMaintenanceTarget target(ExecutionOwnerMutationRequest request) {
        return switch (request.getActionCase()) {
            case ACQUIRE_LEADERSHIP -> request.getAcquireLeadership().getTable();
            case RENEW_LEADERSHIP -> request.getRenewLeadership().getTable();
            case RELEASE_LEADERSHIP -> request.getReleaseLeadership().getTable();
            default -> throw new IllegalArgumentException("Expected a leadership request");
        };
    }

    static void requireUuid(ByteString bytes) {
        require(bytes.size() == 16 && !bytes.equals(ByteString.copyFrom(new byte[16])),
                "Expected a nonzero UUID");
    }

    static void requireTarget(LeadershipPurpose purpose, boolean present, TableMaintenanceTarget target) {
        require((purpose == LeadershipPurpose.TABLE_MAINTENANCE) == present,
                "Wrong leadership target");
        if (present) {
            requireUuid(target.getTableId());
            requireUuid(target.getAttemptId());
        }
    }

    private static void leadership(DataOutputStream out, ExecutionOwnerMutationRequest request) throws IOException {
        boolean acquire = request.hasAcquireLeadership();
        boolean release = request.hasReleaseLeadership();
        int action = acquire ? MAINTENANCE_ACQUIRE : release ? MAINTENANCE_RELEASE : MAINTENANCE_RENEW;
        var purpose = purpose(request);
        var target = target(request);
        requireTarget(purpose, request.getAcquireLeadership().hasTable() || request.getRenewLeadership().hasTable()
                || request.getReleaseLeadership().hasTable(), target);
        if (purpose == LeadershipPurpose.TABLE_MAINTENANCE) {
            out.writeByte(action + 8);
            target.getTableId().writeTo(out);
            target.getAttemptId().writeTo(out);
        } else {
            out.writeByte(purpose == LeadershipPurpose.MAINTENANCE_CONTROL ? action : action + 5);
        }
        if (!acquire) {
            long epoch = release ? request.getReleaseLeadership().getEpoch()
                    : request.getRenewLeadership().getEpoch();
            require(epoch > 0, "Missing leadership predecessor");
            out.writeLong(epoch);
        }
        if (!release) {
            long millis = acquire ? request.getAcquireLeadership().getLeaseMillis()
                    : request.getRenewLeadership().getLeaseMillis();
            require(millis > 0, "Invalid leadership lease");
            out.writeLong(millis);
        }
    }

    static void requireMicros(Instant time) {
        require(time.getNano() % NANOS_PER_MICRO == 0, "Noncanonical exact execution time");
    }

    static byte[] tenantIdBytes(String tenant) {
        if (tenant == null) throw new IllegalArgumentException("Invalid tenant identity");
        require(!tenant.isEmpty() && tenant.length() <= MAX_TENANT_BYTES
                && tenant.equals(tenant.strip())
                && !Character.isSpaceChar(tenant.codePointAt(0))
                && !Character.isSpaceChar(tenant.codePointBefore(tenant.length()))
                && tenant.codePoints().noneMatch(Character::isISOControl)
                && StandardCharsets.UTF_8.newEncoder().canEncode(tenant), "Invalid tenant identity");
        byte[] bytes = tenant.getBytes(StandardCharsets.UTF_8);
        require(bytes.length <= MAX_TENANT_BYTES, "Tenant identity exceeds UTF-8 limit");
        return bytes;
    }

    private static void tenantPermit(DataOutputStream out, ExecutionTenantPermit permit) throws IOException {
        byte[] bytes = tenantIdBytes(permit.getTenantId());
        require(permit.hasMaxConcurrentQueries() && permit.getMaxConcurrentQueries() > 0,
                "Invalid tenant concurrency limit");
        frame(out, bytes);
        out.writeInt(permit.getMaxConcurrentQueries());
    }

    private static void recover(DataOutputStream out, ExecutionOwnerMutationRequest request) throws IOException {
        var recovery = request.getRecoverCoordinatorWork();
        var expected = recovery.getExpected();
        var owner = request.getOwner().getIdentity();
        var reservation = recovery.getReservationOperationId();
        require(recovery.hasExpected() && expected.getOwnerId().equals(owner.getCoordinatorId())
                && !expected.getOwnerIncarnation().equals(owner.getIncarnation())
                && UUID.fromString(reservation).toString().equals(reservation)
                && !request.getOperationId().equals(ByteString.copyFromUtf8(reservation)),
                "Missing original Coordinator process or reservation");
        requireWorkDomain(recovery.getDomainId());
        out.writeByte(RECOVER_WORK);
        expected(out, expected);
        frame(out, recovery.getDomainId().getBytes(StandardCharsets.UTF_8));
        frame(out, reservation.getBytes(StandardCharsets.UTF_8));
    }

    private static void coordinatorWork(DataOutputStream out, ExecutionOwnerMutationRequest request)
            throws IOException {
        boolean exit = request.hasExitCoordinatorWork();
        var action = exit ? request.getExitCoordinatorWork() : request.getReserveCoordinatorWork();
        var old = action.getExpected();
        require(action.hasExpected(), "Missing exact Coordinator predecessor");
        requireSameProcess(request, old);
        requireWorkDomain(action.getDomainId());
        out.writeByte(exit ? 10 : 9);
        expected(out, old);
        frame(out, action.getDomainId().getBytes(StandardCharsets.UTF_8));
    }

    private static void requireSameProcess(ExecutionOwnerMutationRequest request, ExecutionExpectedOwner expected) {
        var owner = request.getOwner().getIdentity();
        require(expected.getOwnerId().equals(owner.getCoordinatorId())
                && expected.getOwnerIncarnation().equals(owner.getIncarnation()), "Missing exact Coordinator predecessor");
    }

    static void requireWorkDomain(String domain) {
        require(domain.length() == UUID_TEXT_LENGTH && UUID.fromString(domain).toString().equals(domain)
                && !domain.equals("00000000-0000-0000-0000-000000000000"), "Invalid Coordinator work domain");
    }

    private static void expected(DataOutputStream out, ExecutionExpectedOwner old) throws IOException {
        require(old.hasFencingToken() && old.getFencingToken() > 0 && old.hasVersion() && old.getVersion() > 0,
                "Missing exact predecessor token or version");
        AnchorIdentity.requireProcess(old.getOwnerId(), old.getOwnerIncarnation());
        frame(out, old.getOwnerId().getBytes(StandardCharsets.UTF_8));
        frame(out, old.getOwnerIncarnation().getBytes(StandardCharsets.UTF_8));
        out.writeLong(old.getFencingToken());
        out.writeLong(old.getVersion());
    }

    private static void frame(DataOutputStream out, byte[] value) throws IOException {
        out.writeShort(value.length);
        out.write(value);
    }
}
