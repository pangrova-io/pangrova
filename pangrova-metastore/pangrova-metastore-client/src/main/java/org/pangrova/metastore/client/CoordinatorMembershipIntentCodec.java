package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaseline;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationProgress;
import org.pangrova.protocol.meta.v1.WorkerWatchPosition;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CoordinatorRegistration;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Objects;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Exact original Rust coordinator_model canonical intent. No protobuf serialization as intent identity. */
final class CoordinatorMembershipIntentCodec {
    private static final int MAX_TEXT_BYTES = 4096;
    private static final int MAX_TCP_PORT = 65535;
    private static final byte[] MEMBERSHIP_DOMAIN =
            "PANGROVA-META-COORDINATOR-MEMBERSHIP-V1\0".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] REGISTRATION_DOMAIN =
            "PANGROVA-META-COORDINATOR-REGISTRATION-V1\0".getBytes(StandardCharsets.US_ASCII);

    private CoordinatorMembershipIntentCodec() {}

    static ByteString intentSha256(CoordinatorMembershipMutationRequest value) {
        WorkerRegistryIntentCodec.requireOpaque(value.getOperationId());
        nonzeroDigest(value.getOriginalCertificateSha256());
        require(value.hasOriginalEnrollmentRevision() && value.getOriginalEnrollmentRevision() != 0,
                "missing exact original enrollment revision");
        var deadline = MetaWireCodec.decodeInstant(value.getAbsoluteDeadline());
        return digest(out -> {
            out.write(MEMBERSHIP_DOMAIN);
            frame(out, value.getOperationId().toByteArray());
            out.write(value.getOriginalCertificateSha256().toByteArray());
            out.writeLong(value.getOriginalEnrollmentRevision());
            out.writeLong(deadline.getEpochSecond());
            out.writeInt(deadline.getNano());
            switch (value.getActionCase()) {
                case REGISTER -> {
                    var action = value.getRegister();
                    require(action.hasRegistration() && action.hasLeaseMillis() && action.getLeaseMillis() > 0,
                            "missing Coordinator register contract");
                    out.writeByte(1);
                    registration(out, action.getRegistration());
                    out.writeByte(action.hasExpected() ? 1 : 0);
                    if (action.hasExpected()) {
                        require(action.getExpected().getIdentity().getCoordinatorId().equals(
                                action.getRegistration().getIdentity().getCoordinatorId()), "foreign predecessor ID");
                        fence(out, action.getExpected());
                    }
                    out.writeLong(action.getLeaseMillis());
                }
                case RENEW -> {
                    var action = value.getRenew();
                    require(action.hasExpected() && action.hasLeaseMillis() && action.getLeaseMillis() > 0,
                            "missing Coordinator renew contract");
                    out.writeByte(2);
                    fence(out, action.getExpected());
                    out.writeLong(action.getLeaseMillis());
                }
                case BEGIN_DRAIN -> {
                    require(value.getBeginDrain().hasExpected(), "missing Coordinator drain fence");
                    out.writeByte(3);
                    fence(out, value.getBeginDrain().getExpected());
                }
                case RETIRE -> {
                    require(value.getRetire().hasExpected(), "missing Coordinator retirement fence");
                    out.writeByte(4);
                    fence(out, value.getRetire().getExpected());
                }
                case MARK_READY -> {
                    var action = value.getMarkReady();
                    require(action.hasExpected() && action.hasBaseline(), "Missing exact Coordinator readiness proof");
                    RegistryReplyCodec.requireToken(action.getCompletedSeal());
                    out.writeByte(5);
                    fence(out, action.getExpected());
                    baseline(out, action.getBaseline());
                }
                case COMMIT_INVALIDATION -> {
                    var action = value.getCommitInvalidation();
                    require(action.hasExpected() && action.hasProgress(), "Missing exact invalidation proof");
                    RegistryReplyCodec.requireToken(action.getCompletedSeal());
                    out.writeByte(6);
                    fence(out, action.getExpected());
                    progress(out, action.getProgress());
                }
                default -> throw new IllegalArgumentException("missing Coordinator membership action");
            }
        });
    }

    static ByteString registrationSha256(CoordinatorRegistration value) {
        return digest(out -> {
            out.write(REGISTRATION_DOMAIN);
            registration(out, value);
        });
    }

    static CoordinatorProcessIdentity actor(CoordinatorMembershipMutationRequest value) {
        return switch (value.getActionCase()) {
            case REGISTER -> value.getRegister().getRegistration().getIdentity();
            case RENEW -> value.getRenew().getExpected().getIdentity();
            case BEGIN_DRAIN -> value.getBeginDrain().getExpected().getIdentity();
            case RETIRE -> value.getRetire().getExpected().getIdentity();
            case MARK_READY -> value.getMarkReady().getExpected().getIdentity();
            case COMMIT_INVALIDATION -> value.getCommitInvalidation().getExpected().getIdentity();
            default -> throw new IllegalArgumentException("missing Coordinator membership action");
        };
    }

    static void requireIdentity(CoordinatorProcessIdentity identity) {
        AnchorIdentity.requireProcess(identity.getCoordinatorId(), identity.getIncarnation());
    }

    static void requireFence(CoordinatorProcessFence fence) {
        require(fence.hasIdentity() && fence.hasGeneration() && fence.getGeneration() != 0
                && fence.hasToken() && fence.getToken() > 0, "missing exact Coordinator fence");
        requireIdentity(fence.getIdentity());
    }

    static void nonzeroDigest(ByteString digest) {
        WorkerRegistryIntentCodec.requireDigest(digest);
        require(!digest.equals(ByteString.copyFrom(new byte[32])), "zero exact digest");
    }

    static void requireBaseline(CoordinatorCatalogBaseline value) {
        require(value.hasCatalogRoute() && value.hasApplied() && value.hasGeneration() && value.getGeneration() != 0
                && value.hasActivationVersion() && value.getActivationVersion() != 0 && value.hasRegistrationRevision()
                && value.getRegistrationRevision() != 0 && value.hasCatalogCount(),
                "Missing exact complete catalog baseline");
        var route = value.getCatalogRoute();
        require(route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))
                && route.hasOwnerEpoch() && route.getOwnerEpoch() != 0
                && route.hasDirectoryRevision() && route.getDirectoryRevision() != 0
                && route.hasAuthorityEpoch() && route.getAuthorityEpoch() != 0,
                "Different source catalog scope or route");
        WorkerRegistryIntentCodec.requireOpaque(route.getClusterIncarnation());
        WorkerRegistryIntentCodec.requireOpaque(route.getGroupId());
        MetaWireCodec.requireLog(value.getApplied());
        require(Long.compareUnsigned(value.getRegistrationRevision(), value.getApplied().getIndex()) <= 0,
                "Registration revision exceeds selected catalog state");
        nonzeroDigest(value.getRegistrationSha256());
        nonzeroDigest(value.getCatalogRosterSha256());
        if (value.hasNewest()) {
            var newest = value.getNewest();
            RegistryReplyCodec.requirePosition(newest);
            require(newest.getSequence() > 0 && MetaWireCodec.covers(newest.getProducingLog(), value.getApplied()),
                    "Catalog watermark exceeds selected applied log");
        }
    }

    private static void baseline(DataOutputStream out, CoordinatorCatalogBaseline value) throws IOException {
        requireBaseline(value);
        var route = value.getCatalogRoute();
        frame(out, route.getClusterIncarnation().toByteArray());
        frame(out, route.getGroupId().toByteArray());
        frame(out, route.getScopeId().toByteArray());
        out.writeLong(route.getOwnerEpoch());
        out.writeLong(route.getDirectoryRevision());
        out.writeLong(route.getAuthorityEpoch());
        log(out, value.getApplied());
        out.writeLong(value.getGeneration());
        out.writeLong(value.getActivationVersion());
        out.writeByte(value.hasNewest() ? 1 : 0);
        if (value.hasNewest()) {
            out.writeLong(value.getNewest().getSequence());
            log(out, value.getNewest().getProducingLog());
        }
        out.writeLong(value.getRegistrationRevision());
        out.write(value.getRegistrationSha256().toByteArray());
        out.writeLong(value.getCatalogCount());
        out.write(value.getCatalogRosterSha256().toByteArray());
    }

    static void requireProgress(CoordinatorCatalogInvalidationProgress value) {
        require(value.hasCatalogRoute() && value.hasApplied() && value.hasGeneration()
                && value.hasActivationVersion() && value.hasRegistrationRevision(), "Missing catalog interval cut");
        var baseline = CoordinatorCatalogBaseline.newBuilder().setCatalogRoute(value.getCatalogRoute())
                .setApplied(value.getApplied()).setGeneration(value.getGeneration())
                .setActivationVersion(value.getActivationVersion())
                .setRegistrationRevision(value.getRegistrationRevision())
                .setRegistrationSha256(value.getRegistrationSha256()).setCatalogCount(0)
                .setCatalogRosterSha256(value.getEventsSha256());
        if (value.hasTo()) baseline.setNewest(value.getTo());
        requireBaseline(baseline.build());
        require(value.hasEventCount() && value.getEventCount() >= 0 && value.getEventCount() <= 128
                && (!value.hasFrom() || value.hasTo()), "Invalid catalog interval bounds");
        long from = value.hasFrom() ? value.getFrom().getSequence() : 0;
        long to = value.hasTo() ? value.getTo().getSequence() : 0;
        if (value.hasFrom()) {
            RegistryReplyCodec.requirePosition(value.getFrom());
            require(MetaWireCodec.covers(value.getFrom().getProducingLog(), value.getApplied()),
                    "Future catalog cursor");
            require(MetaWireCodec.covers(value.getFrom().getProducingLog(), value.getTo().getProducingLog())
                    && (from == to ? value.getFrom().equals(value.getTo())
                    : Long.compareUnsigned(value.getFrom().getProducingLog().getIndex(),
                            value.getTo().getProducingLog().getIndex()) < 0), "Diverging catalog cursor");
        }
        require(from >= 0 && to >= from && to - from == value.getEventCount(), "Catalog interval gap");
    }

    private static void progress(DataOutputStream out, CoordinatorCatalogInvalidationProgress value)
            throws IOException {
        requireProgress(value);
        var route = value.getCatalogRoute();
        frame(out, route.getClusterIncarnation().toByteArray());
        frame(out, route.getGroupId().toByteArray());
        frame(out, route.getScopeId().toByteArray());
        out.writeLong(route.getOwnerEpoch());
        out.writeLong(route.getDirectoryRevision());
        out.writeLong(route.getAuthorityEpoch());
        log(out, value.getApplied());
        out.writeLong(value.getGeneration());
        out.writeLong(value.getActivationVersion());
        position(out, value.hasFrom(), value.getFrom());
        position(out, value.hasTo(), value.getTo());
        out.write(value.getEventsSha256().toByteArray());
        out.writeShort(value.getEventCount());
        out.writeLong(value.getRegistrationRevision());
        out.write(value.getRegistrationSha256().toByteArray());
    }

    private static void position(DataOutputStream out, boolean present, WorkerWatchPosition position)
            throws IOException {
        out.writeByte(present ? 1 : 0);
        if (present) {
            out.writeLong(position.getSequence());
            log(out, position.getProducingLog());
        }
    }

    private static void log(DataOutputStream out, RaftLogId id) throws IOException {
        MetaWireCodec.requireLog(id);
        out.writeLong(id.getTerm());
        out.writeLong(id.getNodeId());
        out.writeLong(id.getIndex());
    }

    private static void registration(DataOutputStream out, CoordinatorRegistration value) throws IOException {
        require(value.hasIdentity() && value.hasHttpPort() && value.getHttpPort() > 0
                && value.getHttpPort() <= MAX_TCP_PORT, "missing exact Coordinator registration");
        requireIdentity(value.getIdentity());
        identity(out, value.getIdentity());
        frame(out, text(value.getHost(), 256));
        out.writeShort(value.getHttpPort());
        out.writeByte(value.hasCapabilities() ? 1 : 0);
        if (value.hasCapabilities()) {
            frame(out, text(value.getCapabilities(), MAX_TEXT_BYTES));
        }
    }

    private static void identity(DataOutputStream out, CoordinatorProcessIdentity value) throws IOException {
        frame(out, value.getCoordinatorId().getBytes(StandardCharsets.UTF_8));
        frame(out, value.getIncarnation().getBytes(StandardCharsets.UTF_8));
    }

    static void fence(DataOutputStream out, CoordinatorProcessFence value) throws IOException {
        requireFence(value);
        identity(out, value.getIdentity());
        out.writeLong(value.getGeneration());
        out.writeLong(value.getToken());
    }

    private static byte[] text(String value, int chars) {
        require(!value.isBlank() && value.indexOf(0) < 0 && value.codePointCount(0, value.length()) <= chars
                && StandardCharsets.UTF_8.newEncoder().canEncode(value), "invalid Coordinator canonical text");
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        require(bytes.length <= MAX_TEXT_BYTES, "Coordinator text exceeds encoded bound");
        return bytes;
    }

    private static void frame(DataOutputStream out, byte[] bytes) throws IOException {
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    static boolean digestEquals(ByteString a, ByteString b) {
        return MessageDigest.isEqual(a.toByteArray(), b.toByteArray());
    }

    @FunctionalInterface
    private interface Encoder {
        void write(DataOutputStream out) throws IOException;
    }

    private static ByteString digest(Encoder encoder) {
        Objects.requireNonNull(encoder);
        try {
            var buffer = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(buffer)) {
                encoder.write(out);
            }
            return WorkerRegistryIntentCodec.sha256(ByteString.copyFrom(buffer.toByteArray()));
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }
}
