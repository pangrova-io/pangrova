package org.pangrova.server.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.ActiveScope;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.ActorReceipt;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.NoPending;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.SnapshotSlot;
import org.pangrova.protocol.meta.v1.RootEnrollActor;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;

/**
 * One administrator invocation for a waiting process. Never runs inside the enrolled host,
 * writes its local ready marker, or repeats a submission to recover a lost receipt.
 */
public final class MetaEnrollmentCommand {
    private static final Logger LOG = LoggerFactory.getLogger(MetaEnrollmentCommand.class);
    private static final ByteString WORKER = ByteString.copyFromUtf8("system/worker-registry/v1");
    private static final ByteString COORDINATOR = ByteString.copyFromUtf8("system/coordinator-registry/v1");
    private static final ByteString EXECUTION = ByteString.copyFromUtf8("system/execution-owner/v1");
    private static final ByteString SOURCE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final int COORDINATOR_ARGUMENTS = 10;
    private static final int WORKER_ARGUMENTS = COORDINATOR_ARGUMENTS + 1;
    private static final Duration CAP = Duration.ofSeconds(10);
    private static final String USAGE = "Expected <admin.yml> <admin-revision> "
            + "inspect-role <worker|coordinator> or <enroll|resolve-enrollment> <worker|coordinator> "
            + "<operation-uuid> <original-deadline> <registry-epoch> <leaf-sha256> <id> <process-uuid> "
            + "[worker-domain-uuid]";

    private MetaEnrollmentCommand() {}

    /** Run one enrollment, exact receipt lookup or read-only registry role inspection. */
    public static void main(String[] args) throws IOException {
        if (args.length < 4) throw new IllegalArgumentException(USAGE);
        long revision = positive(args[1]);
        var registry = registry(args[3]);
        boolean inspect = args[2].equals("inspect-role");
        if (inspect && args.length != 4) throw new IllegalArgumentException(USAGE);
        var request = inspect ? null : enrollment(args);
        try (var deployment = MetaAdministrator.open(Path.of(args[0]))) {
            var authority = deployment.client().rootRecoveryAuthority(deployment.route(), revision);
            if (inspect) {
                LOG.info("event=meta_registry_archive_observed {}", inspectRole(authority, registry, revision));
            } else {
                var receipt = request.execute(authority, revision);
                LOG.info("event=meta_enrollment_receipt operation={} revision={} leaf={} intent={}",
                        request.operation(),
                        receipt.appliedRevision(), hex(receipt.certificateSha256()), hex(receipt.intentSha256()));
            }
        }
    }

    private static ByteString registry(String role) {
        return switch (role) {
            case "worker" -> WORKER;
            case "coordinator" -> COORDINATOR;
            default -> throw new IllegalArgumentException(USAGE);
        };
    }

    static Enrollment enrollment(String[] args) {
        if (args.length < 4) throw new IllegalArgumentException(USAGE);
        boolean worker = registry(args[3]).equals(WORKER);
        if (args.length != (worker ? WORKER_ARGUMENTS : COORDINATOR_ARGUMENTS) || !args[7].matches("[0-9a-f]{64}")
                || args[7].equals("0".repeat(64)) || args[8].isBlank() || !args[8].equals(args[8].strip())
                || args[8].codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException(USAGE);
        }
        boolean resolve = switch (args[2]) {
            case "enroll" -> false;
            case "resolve-enrollment" -> true;
            default -> throw new IllegalArgumentException(USAGE);
        };
        Instant original = Instant.parse(args[5]);
        if (original.getNano() % 1000 != 0) throw new IllegalArgumentException("Microsecond deadline required");
        var builder = RootEnrollActor.newBuilder().setLogicalId(args[8]).setProcessIncarnation(uuid(args[9]))
                .setRegistryAuthorityEpoch(positive(args[6]))
                .setCertificateSha256(ByteString.copyFrom(HexFormat.of().parseHex(args[7])));
        if (worker) {
            builder.setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER)
                    .setWorkerAdmissionDomainId(uuid(args[10]));
        } else {
            builder.setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR)
                    .addAllowedScopeIds(COORDINATOR).addAllowedScopeIds(EXECUTION).addAllowedScopeIds(SOURCE);
        }
        return new Enrollment(uuid(args[4]), original, builder.addAllowedScopeIds(WORKER).build(), resolve);
    }

    record Enrollment(String operation, Instant original, RootEnrollActor actor, boolean resolve) {
        ActorReceipt execute(RootRecoveryAuthorityClient client, long revision) {
            Instant end = MetaCallDeadline.absoluteAfter(CAP);
            if (!resolve && original.isAfter(end)) {
                throw new IllegalArgumentException("Enrollment deadline exceeds ten seconds");
            }
            if (!resolve) end = original;
            var workflow = MetaCallDeadline.start(end, CAP);
            MetaAdministrator.requireCurrent(client, revision, end, workflow);
            byte[] id = operation.getBytes(StandardCharsets.US_ASCII);
            if (resolve) {
                var result = client.resolveEnroll(id, actor, original, end, workflow);
                if (result instanceof ActorReceipt receipt && receipt.active()) return receipt;
                throw new IllegalStateException("Original enrollment is unconfirmed. Do not signal readiness");
            }
            var registry = actor.getRole() == RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_WORKER
                    ? WORKER : COORDINATOR;
            for (ByteString scope : actor.getAllowedScopeIdsList()) {
                var active = activeScope(client, scope, end, workflow);
                if (scope.equals(registry)
                        && active.route().authorityEpoch() != actor.getRegistryAuthorityEpoch()) {
                    throw new IllegalStateException("Registry authority epoch changed");
                }
            }
            var result = client.enroll(id, actor, original, workflow);
            if (result instanceof ActorReceipt receipt && receipt.active()) return receipt;
            throw new IllegalStateException("Enrollment unconfirmed. Resolve the exact original before proceeding");
        }
    }

    private static String inspectRole(RootRecoveryAuthorityClient client, ByteString registry, long revision) {
        var end = MetaCallDeadline.absoluteAfter(CAP);
        var workflow = MetaCallDeadline.start(end, CAP);
        MetaAdministrator.requireCurrent(client, revision, end, workflow);
        var active = activeScope(client, registry, end, workflow);
        var result = client.readRoleSlot(active.route(), NoPending.EXPECTED, end, workflow);
        if (!(result instanceof SnapshotSlot slot)) throw new IllegalStateException("Cannot confirm archive role");
        var observation = slot.observation();
        return "epoch=" + active.route().authorityEpoch() + " applied=" + observation.getApplied().getIndex()
                + " recoveryRole=" + role(observation.getCurrent())
                + " scopedArchiveRole=" + role(observation.getOrdinaryScoped());
    }

    private static String role(RootSnapshotSlotVersion version) {
        if (!version.hasActive()) return "absent";
        return version.getUsageCase() + "/" + (version.getActive() ? "active" : "inactive")
                + "/" + hex(version.getRecordSha256().toByteArray());
    }

    private static ActiveScope activeScope(RootRecoveryAuthorityClient client, ByteString scope,
            Instant end, MetaCallDeadline workflow) {
        var result = client.readScopeStatus(scope, end, workflow);
        if (result instanceof ActiveScope active) return active;
        throw new IllegalStateException("Scope not confirmed active: " + scope.toStringUtf8());
    }

    private static String uuid(String value) {
        var parsed = UUID.fromString(value);
        if (!parsed.toString().equals(value) || parsed.equals(new UUID(0, 0))) {
            throw new IllegalArgumentException("Canonical nonzero UUID required");
        }
        return value;
    }

    private static long positive(String value) {
        long number = Long.parseLong(value);
        if (number <= 0 || !Long.toString(number).equals(value)) throw new IllegalArgumentException(USAGE);
        return number;
    }

    private static String hex(byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }
}
