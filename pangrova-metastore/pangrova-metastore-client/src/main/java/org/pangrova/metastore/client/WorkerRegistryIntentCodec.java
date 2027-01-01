package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerStagePreparation;
import org.pangrova.protocol.meta.v1.WorkerShuffleDeployment;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/** Exact original Rust typed intent and immutable static-record canonical encoding. */
final class WorkerRegistryIntentCodec {
    private static final int MAX_METADATA = 1_048_576;
    private static final int MAX_INVENTORY = 3_145_728;
    private static final int MAX_TEXT = 4096;
    private static final int MAX_IDENTIFIER = 128;
    private static final int MAX_PORT = 65_535;
    private static final int SHA_BYTES = 32;
    private static final int MIME_ASCII_MIN = 33;
    private static final int MIME_ASCII_MAX = 126;
    private static final byte[] DOMAIN = "PANGROVA-META-INTENT-V1\0WORKER_MEMBERSHIP\0"
            .getBytes(StandardCharsets.UTF_8);

    private WorkerRegistryIntentCodec() {}

    @FunctionalInterface
    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    private static ByteString encode(Writer writer) {
        try {
            var buffer = new ByteArrayOutputStream();
            var out = new DataOutputStream(buffer);
            writer.write(out);
            out.flush();
            return ByteString.copyFrom(buffer.toByteArray());
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    static ByteString sha256(ByteString value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (var buffer : value.asReadOnlyByteBufferList()) digest.update(buffer);
            return ByteString.copyFrom(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    static void require(boolean condition, String message) {
        if (!condition) throw new IllegalArgumentException(message);
    }

    static void requireOpaque(ByteString value) {
        require(!value.isEmpty() && value.size() <= MAX_IDENTIFIER, "invalid operation identity");
    }

    static void requireDigest(ByteString value) { require(value.size() == SHA_BYTES, "invalid digest"); }

    private static byte[] utf(String value) {
        require(StandardCharsets.UTF_8.newEncoder().canEncode(value), "invalid UTF-8 identity");
        return value.getBytes(StandardCharsets.UTF_8);
    }

    static WorkerRegistrationIdentity identity(WorkerProcessIdentity value) {
        var identity = new WorkerRegistrationIdentity(value.getWorkerId(), value.getAdmissionDomainId(),
                value.getIncarnationId());
        String id = identity.workerId();
        require(id.codePointCount(0, id.length()) <= MAX_IDENTIFIER && id.indexOf(0) < 0,
                "invalid Worker identity");
        utf(id);
        return identity;
    }

    static void requireFence(WorkerProcessFence value) {
        require(value.hasIdentity() && value.hasGeneration() && value.getGeneration() != 0
                && value.hasFencingToken() && value.getFencingToken() > 0, "incomplete exact Worker fence");
        identity(value.getIdentity());
    }

    private static void frame(DataOutputStream out, byte[] value) throws IOException {
        require(value.length <= MAX_PORT, "original frame too large");
        out.writeShort(value.length);
        out.write(value);
    }

    private static void longText(DataOutputStream out, String value) throws IOException {
        byte[] bytes = utf(value);
        require(bytes.length <= MAX_METADATA, "original metadata text too large");
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static void writeIdentity(DataOutputStream out, WorkerProcessIdentity identity) throws IOException {
        identity(identity);
        frame(out, utf(identity.getWorkerId()));
        frame(out, utf(identity.getAdmissionDomainId()));
        frame(out, utf(identity.getIncarnationId()));
    }

    private static void writeFence(DataOutputStream out, WorkerProcessFence fence) throws IOException {
        requireFence(fence);
        writeIdentity(out, fence.getIdentity());
        out.writeLong(fence.getGeneration());
        out.writeLong(fence.getFencingToken());
    }

    private static void writeInstant(DataOutputStream out, AnchorInstant value) throws IOException {
        MetaWireCodec.decodeInstant(value);
        out.writeLong(value.getEpochSecond());
        out.writeInt(value.getNano());
    }

    private static boolean validPort(int port) { return Integer.compareUnsigned(port, MAX_PORT) <= 0; }

    private static int metadataBytes(WorkerRegistration r) {
        int bound = MAX_METADATA;
        long bytes = 256L;
        for (String s : new String[] {r.getIdentity().getWorkerId(), r.getIdentity().getAdmissionDomainId(),
                r.getIdentity().getIncarnationId(), r.getHost()}) {
            bytes += utf(s).length + 2L;
        }
        if (r.hasRackId()) bytes += utf(r.getRackId()).length + 4L;
        for (String s : r.getDataLocalityList()) {
            bytes += utf(s).length + 4L;
            require(bytes <= bound, "Worker metadata too large");
        }
        if (r.hasShuffle() && r.getShuffle().hasProvider()) bytes += utf(r.getShuffle().getProvider()).length + 2L;
        if (r.hasStage()) {
            for (String s : r.getStage().getAllowedMimeTypesList()) bytes += utf(s).length + 2L;
        }
        require(bytes <= bound, "Worker metadata too large");
        return (int) bytes;
    }

    private static void requireRegistration(WorkerRegistration r) {
        require(r.hasIdentity(), "missing Worker registration identity");
        identity(r.getIdentity());
        require(r.getHost().matches("[A-Za-z0-9][A-Za-z0-9.-]{0,252}"), "invalid Worker host");
        require(r.hasHttpPort() && validPort(r.getHttpPort()) && r.hasTransportPort()
                && validPort(r.getTransportPort()) && r.hasResultPort() && validPort(r.getResultPort())
                && r.hasCopyTlsPort() && validPort(r.getCopyTlsPort()), "missing or invalid Worker ports");
        require(r.hasProtocolVersion() && r.getProtocolVersion() == 2 && r.hasCdcIngestSupported(),
                "missing original Worker protocol presence");
        require(!r.getCapabilityInventory().isEmpty() && r.getCapabilityInventory().size() <= MAX_INVENTORY,
                "original inventory outside exact bound");
        if (r.hasShuffle()) requireShuffle(r.getShuffle());
        if (r.hasStage()) {
            var stage = r.getStage();
            require(r.getCopyTlsPort() != 0 && stage.hasMaxSourceBytes() && stage.getMaxSourceBytes() > 0
                    && validStageMode(stage.getMode())
                    && stage.getAllowedMimeTypesCount() > 0
                    && stage.getAllowedMimeTypesCount() <= MAX_IDENTIFIER, "invalid original Stage enrollment");
            requireDigest(stage.getBackendScopeSha256());
            String previous = null;
            for (String mime : stage.getAllowedMimeTypesList()) {
                require(!mime.isEmpty() && mime.length() <= MAX_IDENTIFIER
                        && mime.chars().allMatch(c -> c >= MIME_ASCII_MIN && c <= MIME_ASCII_MAX)
                        && (previous == null || previous.compareTo(mime) < 0), "invalid exact Stage MIME roster");
                previous = mime;
            }
        }
        metadataBytes(r);
    }

    private static void requireShuffle(WorkerShuffleDeployment shuffle) {
        if (shuffle.getMode() == WorkerShuffleDeployment.Mode.REMOTE) {
            require(shuffle.hasProvider() && shuffle.getProvider().matches("[a-z][a-z0-9-]*")
                    && utf(shuffle.getProvider()).length <= MAX_TEXT, "invalid remote shuffle provider");
        } else {
            require(!shuffle.hasProvider() && (shuffle.getMode() == WorkerShuffleDeployment.Mode.LOCAL
                    || shuffle.getMode() == WorkerShuffleDeployment.Mode.NATIVE), "invalid shuffle mode");
        }
    }

    private static boolean validStageMode(WorkerStagePreparation.Mode mode) {
        return switch (mode) {
            case EXACT_VERSIONED, GOVERNED_CONTENT -> true;
            case MODE_UNSPECIFIED, UNRECOGNIZED -> false;
        };
    }

    private static void writeRegistration(DataOutputStream out, WorkerRegistration r) throws IOException {
        requireRegistration(r);
        writeIdentity(out, r.getIdentity());
        frame(out, utf(r.getHost()));
        out.writeShort(r.getHttpPort());
        out.writeShort(r.getTransportPort());
        out.writeShort(r.getProtocolVersion());
        out.writeBoolean(r.hasRackId());
        if (r.hasRackId()) longText(out, r.getRackId());
        out.writeInt(r.getDataLocalityCount());
        for (String s : r.getDataLocalityList()) longText(out, s);
        out.writeShort(r.getResultPort());
        out.writeShort(r.getCopyTlsPort());
        out.writeByte(r.hasShuffle() ? r.getShuffle().getModeValue() : 0);
        if (r.hasShuffle() && r.getShuffle().hasProvider()) frame(out, utf(r.getShuffle().getProvider()));
        out.writeBoolean(r.getCdcIngestSupported());
        out.writeByte(r.hasStage() ? r.getStage().getModeValue() : 0);
        if (r.hasStage()) {
            var stage = r.getStage();
            stage.getBackendScopeSha256().writeTo(out);
            out.writeLong(stage.getMaxSourceBytes());
            out.writeShort(stage.getAllowedMimeTypesCount());
            for (String mime : stage.getAllowedMimeTypesList()) frame(out, utf(mime));
        }
        out.writeInt(r.getCapabilityInventory().size());
        r.getCapabilityInventory().writeTo(out);
    }

    static ByteString registrationPayload(WorkerRegistration r) { return encode(out -> writeRegistration(out, r)); }

    /** Exact root-admin pool ID. Unicode White_Space rejection matches the sole Rust owner. */
    private static final int MAX_QUALIFIED_POOL_CODE_POINTS = 255;

    static java.util.Optional<String> qualifiedPool(boolean present, String value) {
        if (!present) return java.util.Optional.empty();
        utf(value);
        require(value.codePointCount(0, value.length()) <= MAX_QUALIFIED_POOL_CODE_POINTS && value.indexOf(0) < 0
                        && !value.codePoints().allMatch(WorkerRegistryIntentCodec::poolWhitespace),
                "invalid exact qualified Worker pool");
        return java.util.Optional.of(value);
    }

    private static boolean poolWhitespace(int cp) {
        return ("\t\n\013\f\r \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006"
                + "\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000").indexOf(cp) >= 0;
    }

    static ByteString staticRecord(WorkerProcessFence fence, long revision, AnchorInstant registeredAt,
                                   WorkerRegistration registration, java.util.Optional<String> qualifiedPool) {
        require(revision != 0 && fence.getIdentity().equals(registration.getIdentity())
                && registeredAt.getNano() % 1000 == 0, "invalid exact static record");
        return encode(out -> {
            writeFence(out, fence);
            out.writeLong(revision);
            writeInstant(out, registeredAt);
            writeRegistration(out, registration);
            out.writeBoolean(qualifiedPool.isPresent());
            if (qualifiedPool.isPresent()) {
                longText(out, qualifiedPool(true, qualifiedPool.orElseThrow()).orElseThrow());
            }
        });
    }

    static WorkerProcessIdentity intentIdentity(WorkerMutationRequest request) {
        return switch (request.getActionCase()) {
            case REGISTER -> request.getRegister().getRegistration().getIdentity();
            case REFRESH -> request.getRefresh().getRegistration().getIdentity();
            case REPLACE -> request.getReplace().getRegistration().getIdentity();
            case RENEW -> request.getRenew().getExpected().getIdentity();
            case MARK_READY -> request.getMarkReady().getExpected().getIdentity();
            case BEGIN_DRAIN -> request.getBeginDrain().getExpected().getIdentity();
            case UNREGISTER -> request.getUnregister().getExpected().getIdentity();
            case ACTION_NOT_SET -> throw new IllegalArgumentException("missing typed Worker action");
        };
    }

    static ByteString intentDigest(WorkerMutationRequest request) {
        requireOpaque(request.getOperationId());
        require(request.hasRoute() && request.hasAbsoluteDeadline(), "missing Worker intent route/deadline");
        return sha256(encode(out -> {
            out.write(DOMAIN);
            frame(out, request.getRoute().getScopeId().toByteArray());
            frame(out, request.getOperationId().toByteArray());
            writeIdentity(out, intentIdentity(request));
            switch (request.getActionCase()) {
                case REGISTER -> {
                    var a = request.getRegister();
                    require(a.hasRegistration() && a.hasLeaseMillis() && a.getLeaseMillis() > 0, "invalid register");
                    registrationAction(out, 1, null, a.getRegistration(), a.getLeaseMillis());
                }
                case REFRESH -> {
                    var a = request.getRefresh();
                    require(a.hasExpected() && a.hasRegistration() && a.hasLeaseMillis() && a.getLeaseMillis() > 0
                            && a.getExpected().getIdentity().equals(a.getRegistration().getIdentity()),
                            "invalid refresh");
                    registrationAction(out, 2, a.getExpected(), a.getRegistration(), a.getLeaseMillis());
                }
                case REPLACE -> {
                    var a = request.getReplace();
                    require(a.hasExpectedPredecessor() && a.hasRegistration() && a.hasLeaseMillis()
                            && a.getLeaseMillis() > 0 && !a.getExpectedPredecessor().getIdentity()
                            .equals(a.getRegistration().getIdentity()), "invalid replace");
                    registrationAction(out, 3, a.getExpectedPredecessor(), a.getRegistration(), a.getLeaseMillis());
                }
                case RENEW -> {
                    var a = request.getRenew();
                    require(a.hasExpected() && a.hasLeaseMillis() && a.getLeaseMillis() > 0, "invalid renew");
                    out.writeByte(2);
                    writeFence(out, a.getExpected());
                    out.writeLong(a.getLeaseMillis());
                }
                case MARK_READY -> {
                    var a = request.getMarkReady();
                    require(a.hasExpected() && a.hasRegistrationRevision() && a.getRegistrationRevision() != 0,
                            "invalid ready");
                    requireDigest(a.getRegistrationRecordSha256());
                    out.writeByte(3);
                    writeFence(out, a.getExpected());
                    out.writeLong(a.getRegistrationRevision());
                    a.getRegistrationRecordSha256().writeTo(out);
                }
                case BEGIN_DRAIN -> {
                    require(request.getBeginDrain().hasExpected(), "invalid drain");
                    out.writeByte(4);
                    writeFence(out, request.getBeginDrain().getExpected());
                }
                case UNREGISTER -> {
                    require(request.getUnregister().hasExpected(), "invalid unregister");
                    out.writeByte(5);
                    writeFence(out, request.getUnregister().getExpected());
                }
                default -> throw new IllegalArgumentException("missing typed Worker action");
            }
            writeInstant(out, request.getAbsoluteDeadline());
        }));
    }

    private static void registrationAction(DataOutputStream out, int mode, WorkerProcessFence expected,
                                           WorkerRegistration registration, long leaseMillis) throws IOException {
        out.writeByte(1);
        out.writeByte(mode);
        out.writeBoolean(expected != null);
        if (expected != null) {
            require(expected.getIdentity().getWorkerId().equals(registration.getIdentity().getWorkerId()),
                    "different logical Worker predecessor");
            writeFence(out, expected);
        }
        writeRegistration(out, registration);
        out.writeLong(leaseMillis);
    }
}
