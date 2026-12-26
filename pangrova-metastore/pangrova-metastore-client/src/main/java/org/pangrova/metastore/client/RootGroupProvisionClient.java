package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRootGroupStatusRequest;
import org.pangrova.protocol.meta.v1.ReadRootGroupStatusResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveRootGroupRequest;
import org.pangrova.protocol.meta.v1.ResolveRootGroupResponse;
import org.pangrova.protocol.meta.v1.RootGroupMutationReceipt;
import org.pangrova.protocol.meta.v1.RootGroupMutationRequest;
import org.pangrova.protocol.meta.v1.RootGroupMutationResponse;
import org.pangrova.protocol.meta.v1.RootGroupObservation;
import org.pangrova.protocol.meta.v1.RootGroupPending;
import org.pangrova.protocol.meta.v1.RootGroupProvision;
import org.pangrova.protocol.meta.v1.RootGroupProvisionServiceGrpc;
import org.pangrova.protocol.meta.v1.RootGroupQualified;
import org.pangrova.protocol.meta.v1.RootGroupRefresh;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Objects;

/**
 * Thin operator client for {@code RootGroupProvisionService} over the selected root channel.
 * The original canonical {@code RootGroupIntent} bytes are parsed and bound to the selected
 * root route, administrator identity and exact receipt/status expectations.
 */
@Internal
public final class RootGroupProvisionClient {
    private static final ByteString ROOT_SCOPE = ByteString.copyFromUtf8("system/root-directory/v1");
    private static final byte[] ZERO_DIGEST = new byte[32];
    private static final byte[] INTENT_PREFIX =
            "PANGROVA-META-ROOT-GROUP-INTENT-V1\0".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] MANIFEST_PREFIX =
            "PANGROVA-META-NONROOT-BOOTSTRAP-MANIFEST-V1\0".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] BODY_PREFIX =
            "PANGROVA-META-NONROOT-BOOTSTRAP-BODY-V1\0".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] REFRESH_PREFIX =
            "PANGROVA-META-NONROOT-BOOTSTRAP-REFRESH-V1\0".getBytes(StandardCharsets.US_ASCII);
    private static final int MAX_RESPONSE_BYTES = 16 * 1024;
    private static final int MAX_MANIFEST_BYTES = 512 * 1024;
    private static final int MAX_DESCRIPTOR_BYTES = 320 * 1024;
    private static final int MAX_BODY_BYTES = 1024;
    private static final int BYTE_MASK = 0xff;
    private static final int MAX_ACK_PROOF_BYTES = 16 * 1024;
    private static final int MAX_INTENT_BYTES = MAX_MANIFEST_BYTES + 4096 + MAX_ACK_PROOF_BYTES;
    private static final int MAX_ID_BYTES = 128;
    private static final int LOG_ID_BYTES = 24;
    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private static final Duration CAP = Duration.ofSeconds(10);
    private static final MethodDescriptor<RootGroupMutationRequest, RootGroupMutationResponse> MUTATE =
            MetaWireCodec.orderedRequest(MetaWireCodec.strict(
                    RootGroupProvisionServiceGrpc.getMutateRootGroupMethod(),
                    RootGroupMutationResponse.parser(), MAX_RESPONSE_BYTES));
    private static final MethodDescriptor<ResolveRootGroupRequest, ResolveRootGroupResponse> RESOLVE =
            MetaWireCodec.orderedRequest(MetaWireCodec.strict(
                    RootGroupProvisionServiceGrpc.getResolveRootGroupMethod(),
                    ResolveRootGroupResponse.parser(), MAX_RESPONSE_BYTES));
    private static final MethodDescriptor<ReadRootGroupStatusRequest, ReadRootGroupStatusResponse> READ_STATUS =
            MetaWireCodec.strict(RootGroupProvisionServiceGrpc.getReadRootGroupStatusMethod(),
                    ReadRootGroupStatusResponse.parser(), MAX_RESPONSE_BYTES);
    private final Channel channel;
    private final ReadRoute selectedRoute;
    private final ByteString localLeafSha256;

    RootGroupProvisionClient(Channel channel, MetaRoute route, ByteString localLeafSha256) {
        this.channel = Objects.requireNonNull(channel);
        this.selectedRoute = MetaWireCodec.encodeRoute(Objects.requireNonNull(route));
        if (!ROOT_SCOPE.equals(selectedRoute.getScopeId())) {
            throw new IllegalArgumentException("Root group provisioning requires the canonical root route");
        }
        this.localLeafSha256 = Objects.requireNonNull(localLeafSha256);
        if (localLeafSha256.size() != 32 || Arrays.equals(localLeafSha256.toByteArray(), ZERO_DIGEST)) {
            throw new IllegalArgumentException("Missing local administrator certificate identity");
        }
    }

    /** Submits one exact original signed provision/refresh intent; never retries an unknown result. */
    public RootGroupMutationResponse mutate(ByteString originalIntent) {
        var sealed = decodeIntent(originalIntent);
        requireLocalAdministrator(sealed);
        var deadline = MetaCallDeadline.start(sealed.absoluteDeadline(), CAP);
        return MetaUnaryInvoker.invoke(channel, MUTATE, sealed.original(), deadline,
                "Invalid root group mutation response", response -> {
                    switch (response.getResultCase()) {
                        case RECEIPT -> requireReceipt(sealed, response.getReceipt());
                        case UNAVAILABLE -> MetaReasonChecks.rootRecoveryUnavailable(response.getUnavailable(),
                                "Unknown root group unavailable reason");
                        default -> throw new IllegalArgumentException("Missing root group mutation result");
                    }
                });
    }

    /** Reports the exact durable result of the original intent under a fresh status deadline. */
    public ResolveRootGroupResponse resolve(ByteString originalIntent, Instant statusDeadline) {
        Objects.requireNonNull(statusDeadline);
        var sealed = decodeIntent(originalIntent);
        requireLocalAdministrator(sealed);
        var deadline = statusDeadline.truncatedTo(ChronoUnit.MICROS);
        var request = ResolveRootGroupRequest.newBuilder().setOriginal(sealed.original())
                .setStatusDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var workflow = MetaCallDeadline.start(deadline, CAP);
        return MetaUnaryInvoker.invoke(channel, RESOLVE, request, workflow,
                "Invalid root group resolve response", response -> {
                    switch (response.getResultCase()) {
                        case RECEIPT -> requireReceipt(sealed, response.getReceipt());
                        case MISSING -> requireMissing(sealed, response.getMissing());
                        case UNAVAILABLE -> MetaReasonChecks.rootRecoveryUnavailable(response.getUnavailable(),
                                "Unknown root group unavailable reason");
                        default -> throw new IllegalArgumentException("Missing root group resolve result");
                    }
                });
    }

    /** Reads current pending/qualified state for the group selected by the original intent. */
    public ReadRootGroupStatusResponse readStatus(ByteString originalIntent, Instant deadline) {
        Objects.requireNonNull(deadline);
        var sealed = decodeIntent(originalIntent);
        var absolute = deadline.truncatedTo(ChronoUnit.MICROS);
        var request = ReadRootGroupStatusRequest.newBuilder().setRootRoute(sealed.rootRoute())
                .setGroupId(sealed.groupId())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(absolute)).build();
        var workflow = MetaCallDeadline.start(absolute, CAP);
        return MetaUnaryInvoker.invoke(channel, READ_STATUS, request, workflow,
                "Invalid root group status response", response -> {
                    switch (response.getResultCase()) {
                        case OBSERVATION -> requireObservation(sealed, response.getObservation(),
                                request.getAbsoluteDeadline());
                        case UNAVAILABLE -> MetaReasonChecks.rootRecoveryUnavailable(response.getUnavailable(),
                                "Unknown root group unavailable reason");
                        default -> throw new IllegalArgumentException("Missing root group status result");
                    }
                });
    }

    private SealedIntent decodeIntent(ByteString originalIntent) {
        Objects.requireNonNull(originalIntent);
        byte[] raw = originalIntent.toByteArray();
        if (raw.length == 0 || raw.length > MAX_INTENT_BYTES) {
            throw new IllegalArgumentException("Invalid bounded original root group intent");
        }
        try {
            var cursor = new Cursor(raw);
            cursor.prefix(INTENT_PREFIX);
            byte[] operationId = cursor.frame16(MAX_ID_BYTES);
            if (operationId.length == 0) throw invalid("empty root group operation identity");
            byte[] certificate = cursor.bytes(32);
            if (Arrays.equals(certificate, ZERO_DIGEST)) {
                throw invalid("root group intent has no administrator certificate");
            }
            long revision = cursor.u64();
            if (revision == 0) throw invalid("missing root group administrator revision");
            var deadline = cursor.instant();
            int action = cursor.u8();
            int actionStart = cursor.position();
            byte[] actionBytes = Arrays.copyOfRange(raw, actionStart, raw.length);
            cursor.position(raw.length);
            cursor.finish();
            SealedAction sealedAction = switch (action) {
                case 1 -> parseProvision(actionBytes, operationId);
                case 2 -> parseRefresh(actionBytes);
                default -> throw invalid("unsupported root group intent action");
            };
            if (!sealedAction.rootRoute().equals(selectedRoute)) {
                throw invalid("root group intent route differs from the selected root route");
            }
            var intentSha256 = ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(raw));
            RootGroupMutationRequest.Builder original = RootGroupMutationRequest.newBuilder()
                    .setRootRoute(sealedAction.rootRoute())
                    .setOperationId(ByteString.copyFrom(operationId))
                    .setOriginalAdminCertificateSha256(ByteString.copyFrom(certificate))
                    .setOriginalAdminEnrollmentRevision(revision)
                    .setAbsoluteDeadline(deadline.wire())
                    .setIntentSha256(intentSha256);
            switch (action) {
                case 1 -> original.setProvision(RootGroupProvision.newBuilder()
                        .setSignedCanonicalManifest(ByteString.copyFrom(sealedAction.signedAction())).build());
                case 2 -> original.setRefresh(RootGroupRefresh.newBuilder()
                        .setGroupId(sealedAction.groupId())
                        .setSignedCanonicalRefresh(ByteString.copyFrom(sealedAction.signedAction())).build());
                default -> throw invalid("unsupported root group intent action");
            }
            return new SealedIntent(sealedAction.rootRoute(), sealedAction.groupId(), intentSha256,
                    ByteString.copyFrom(certificate), deadline.instant(), original.build(), sealedAction);
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    private SealedAction parseProvision(byte[] actionBytes, byte[] intentOperationId) {
        var action = new Cursor(actionBytes);
        byte[] manifestBytes = action.frame32(MAX_MANIFEST_BYTES);
        byte[] operatorKey = action.bytes(32);
        if (Arrays.equals(operatorKey, ZERO_DIGEST)) throw invalid("missing root group operator key");
        action.bytes(64);
        action.finish();
        var manifest = new Cursor(manifestBytes);
        manifest.prefix(MANIFEST_PREFIX);
        byte[] manifestOperationId = manifest.frame16(MAX_ID_BYTES);
        if (manifestOperationId.length == 0 || !Arrays.equals(manifestOperationId, intentOperationId)) {
            throw invalid("signed root group manifest binds a different operation");
        }
        manifest.bytes(LOG_ID_BYTES);
        requireNonzero(manifest.bytes(32), "root group root descriptor digest");
        manifest.bytes(8);
        var notBefore = manifest.instant();
        var expires = manifest.instant();
        if (notBefore.compareTo(expires) >= 0) throw invalid("root group manifest validity window is empty");
        manifest.frame32(MAX_DESCRIPTOR_BYTES);
        byte[] bodyBytes = manifest.frame32(MAX_BODY_BYTES);
        manifest.finish();
        var body = new Cursor(bodyBytes);
        body.prefix(BODY_PREFIX);
        ReadRoute route = body.route();
        byte[] groupId = body.frame16(MAX_ID_BYTES);
        if (groupId.length == 0) throw invalid("missing root group target group");
        requireNonzero(body.bytes(32), "root group target descriptor digest");
        requireNonzero(body.bytes(32), "root group initial membership digest");
        for (int field = 0; field < 5; field++) {
            if (body.u64() == 0) throw invalid("missing root group target bound");
        }
        body.finish();
        var commitment = ByteString.copyFrom(sha256(manifestBytes));
        return new SealedAction(route, ByteString.copyFrom(groupId), RootGroupMutationReceipt.Outcome.PROVISIONED,
                commitment, null, actionBytes);
    }

    private SealedAction parseRefresh(byte[] actionBytes) {
        var action = new Cursor(actionBytes);
        byte[] groupId = action.frame16(MAX_ID_BYTES);
        if (groupId.length == 0) throw invalid("missing root group refresh group");
        int signedStart = action.position();
        byte[] signedAction = Arrays.copyOfRange(actionBytes, signedStart, actionBytes.length);
        byte[] canonical = action.frame32(MAX_BODY_BYTES);
        byte[] operatorKey = action.bytes(32);
        if (Arrays.equals(operatorKey, ZERO_DIGEST)) throw invalid("missing root group refresh operator key");
        action.bytes(64);
        action.finish();
        var refresh = new Cursor(canonical);
        refresh.prefix(REFRESH_PREFIX);
        requireNonzero(refresh.bytes(32), "root group original manifest digest");
        LogId created = refresh.logId();
        if (created.index() == 0) throw invalid("root group refresh has no original creation position");
        requireNonzero(refresh.bytes(32), "root group previous authorization digest");
        ReadRoute route = refresh.route();
        refresh.bytes(LOG_ID_BYTES);
        requireNonzero(refresh.bytes(32), "root group current root descriptor digest");
        var notBefore = refresh.instant();
        var expires = refresh.instant();
        if (notBefore.compareTo(expires) >= 0) throw invalid("root group refresh validity window is empty");
        refresh.finish();
        var commitment = ByteString.copyFrom(sha256(canonical));
        return new SealedAction(route, ByteString.copyFrom(groupId), RootGroupMutationReceipt.Outcome.REFRESHED,
                commitment, created, signedAction);
    }

    private void requireLocalAdministrator(SealedIntent sealed) {
        if (!sealed.administratorCertificate().equals(localLeafSha256)) {
            throw invalid("root group intent is not sealed by the selected administrator certificate");
        }
    }

    private static void requireReceipt(SealedIntent sealed, RootGroupMutationReceipt receipt) {
        var original = sealed.original();
        require(receipt.getOperationId().equals(original.getOperationId())
                && receipt.getIntentSha256().equals(sealed.intentSha256())
                && receipt.getOriginalDeadline().equals(original.getAbsoluteDeadline())
                && receipt.getGroupId().equals(sealed.groupId()), "Foreign root group mutation receipt");
        LogId created = logId(receipt.getCreated());
        LogId changed = logId(receipt.getChanged());
        if (created.index() == 0 || !MetaWireCodec.covers(receipt.getCreated(), receipt.getChanged())) {
            throw invalid("Invalid root group receipt log ordering");
        }
        var expected = sealed.action();
        var outcome = switch (receipt.getOutcome()) {
            case PROVISIONED -> RootGroupMutationReceipt.Outcome.PROVISIONED;
            case REFRESHED -> RootGroupMutationReceipt.Outcome.REFRESHED;
            case ACTIVATED -> throw invalid("Unexpected root group activation outcome");
            case OUTCOME_UNSPECIFIED, UNRECOGNIZED -> throw invalid("Unknown root group outcome");
        };
        require(outcome == expected.outcome(), "Different root group receipt outcome");
        if (expected.created() == null) {
            require(created.equals(changed), "Provision receipt changed an unrelated group");
        } else {
            require(created.equals(expected.created()), "Refresh receipt changed another creation position");
        }
        require(requireDigest(receipt.getCommitmentSha256(), "root group receipt commitment")
                .equals(expected.commitmentSha256()), "Different root group signed commitment");
    }

    private static void requireMissing(SealedIntent sealed,
            org.pangrova.protocol.meta.v1.RootRecoveryOperationMissing missing) {
        require(missing.getOperationId().equals(sealed.original().getOperationId())
                && missing.getIntentSha256().equals(sealed.intentSha256()),
                "Foreign root group operation status");
        requireApplied(missing.getApplied(), "missing root group operation applied cut");
    }

    private static void requireObservation(SealedIntent sealed, RootGroupObservation observation,
            AnchorInstant deadline) {
        require(observation.getGroupId().equals(sealed.groupId()), "Different root group observation");
        requireApplied(observation.getApplied(), "root group observation applied cut");
        require(observation.hasObservedAt(), "Missing root group observation instant");
        Instant observed = MetaWireCodec.decodeInstant(observation.getObservedAt());
        if (observed.getNano() % 1_000 != 0
                || !observed.isBefore(MetaWireCodec.decodeInstant(deadline))) {
            throw invalid("Root group observation is outside the request deadline");
        }
        switch (observation.getStateCase()) {
            case ABSENT -> { }
            case PENDING -> requirePending(observation.getPending(), observation.getApplied());
            case QUALIFIED -> requireQualified(observation.getQualified(), observation.getApplied());
            default -> throw invalid("Missing root group state");
        }
    }

    private static void requirePending(RootGroupPending pending, RaftLogId applied) {
        LogId created = logId(pending.getCreated());
        LogId changed = logId(pending.getChanged());
        if (created.index() == 0 || !MetaWireCodec.covers(pending.getCreated(), pending.getChanged())
                || !MetaWireCodec.covers(pending.getChanged(), applied)) {
            throw invalid("Invalid pending root group log ordering");
        }
        if (!pending.hasExpiresAt()) throw invalid("Missing pending root group authorization expiry");
        MetaWireCodec.decodeInstant(pending.getExpiresAt());
        var manifest = requireDigest(pending.getManifestSha256(), "pending root group manifest");
        var authorization = requireDigest(pending.getAuthorizationSha256(),
                "pending root group authorization");
        if (created.equals(changed) && !authorization.equals(manifest)) {
            throw invalid("Pending root group changed authorization without a refresh position");
        }
    }

    private static void requireQualified(RootGroupQualified qualified, RaftLogId applied) {
        logId(qualified.getCreated());
        var activated = logId(qualified.getActivated());
        logId(qualified.getInitialMembership());
        logId(qualified.getBootstrapCommitted());
        if (!MetaWireCodec.covers(qualified.getActivated(), applied)
                || activated.index() == 0) {
            throw invalid("Qualified root group activation follows the selected cut");
        }
        requireDigest(qualified.getManifestSha256(), "qualified root group manifest");
        requireDigest(qualified.getBodySha256(), "qualified root group body");
        requireDigest(qualified.getDescriptorSha256(), "qualified root group descriptor");
        requireDigest(qualified.getProofSha256(), "qualified root group proof");
    }

    private static LogId logId(RaftLogId value) {
        MetaWireCodec.requireLog(value);
        return new LogId(value.getTerm(), value.getNodeId(), value.getIndex());
    }

    private static void requireApplied(RaftLogId applied, String field) {
        MetaWireCodec.requireLog(applied);
        if (applied.getIndex() == 0) throw invalid("Missing " + field);
    }

    private static ByteString requireDigest(ByteString value, String field) {
        if (value.size() != 32 || Arrays.equals(value.toByteArray(), ZERO_DIGEST)) {
            throw invalid("Missing or zero " + field);
        }
        return value;
    }

    private static void requireNonzero(byte[] value, String field) {
        if (value.length != 32 || Arrays.equals(value, ZERO_DIGEST)) {
            throw invalid("Missing or zero " + field);
        }
    }

    private static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw invalid(message);
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }

    private record LogId(long term, long nodeId, long index) {}

    private record SealedAction(ReadRoute rootRoute, ByteString groupId,
            RootGroupMutationReceipt.Outcome outcome, ByteString commitmentSha256, LogId created,
            byte[] signedAction) {}

    private record SealedIntent(ReadRoute rootRoute, ByteString groupId, ByteString intentSha256,
            ByteString administratorCertificate, Instant absoluteDeadline, RootGroupMutationRequest original,
            SealedAction action) {}

    private record IntentInstant(long second, int nano) implements Comparable<IntentInstant> {
        Instant instant() { return Instant.ofEpochSecond(second, nano); }

        AnchorInstant wire() {
            return AnchorInstant.newBuilder().setEpochSecond(second).setNano(nano).build();
        }

        @Override
        public int compareTo(IntentInstant other) {
            int bySecond = Long.compare(second, other.second);
            return bySecond != 0 ? bySecond : Integer.compare(nano, other.nano);
        }
    }

    private static final class Cursor {
        private final byte[] bytes;
        private int position;

        Cursor(byte[] bytes) { this.bytes = bytes; }

        int position() { return position; }

        void position(int value) { position = value; }

        void finish() {
            if (position != bytes.length) throw invalid("Trailing bytes in canonical root group intent");
        }

        void prefix(byte[] expected) {
            if (bytes.length - position < expected.length
                    || !Arrays.equals(Arrays.copyOfRange(bytes, position, position + expected.length), expected)) {
                throw invalid("Invalid canonical root group domain prefix");
            }
            position += expected.length;
        }

        byte[] bytes(int count) {
            if (count < 0 || bytes.length - position < count) throw invalid("Truncated root group canonical body");
            byte[] value = Arrays.copyOfRange(bytes, position, position + count);
            position += count;
            return value;
        }

        int u8() { return bytes(1)[0] & BYTE_MASK; }

        int u16() {
            byte[] value = bytes(2);
            return (value[0] & BYTE_MASK) << 8 | value[1] & BYTE_MASK;
        }

        long u32() { return Integer.toUnsignedLong((u16() << 16) | u16()); }

        long u64() {
            long high = u32();
            long low = u32();
            return high << 32 | low;
        }

        byte[] frame16(int max) {
            int length = u16();
            if (length > max) throw invalid("Oversized root group frame");
            return bytes(length);
        }

        byte[] frame32(int max) {
            long length = u32();
            if (length == 0 || length > max) throw invalid("Invalid root group frame length");
            return bytes((int) length);
        }

        LogId logId() {
            long term = u64();
            long node = u64();
            long index = u64();
            return new LogId(term, node, index);
        }

        IntentInstant instant() {
            long second = u64();
            long nano = u32();
            if (nano >= NANOS_PER_SECOND) throw invalid("Invalid root group instant");
            return new IntentInstant(second, (int) nano);
        }

        ReadRoute route() {
            byte[] cluster = frame16(MAX_ID_BYTES);
            byte[] group = frame16(MAX_ID_BYTES);
            byte[] scope = frame16(MAX_ID_BYTES);
            long ownerEpoch = u64();
            long directoryRevision = u64();
            long authorityEpoch = u64();
            if (cluster.length == 0 || group.length == 0 || scope.length == 0
                    || ownerEpoch == 0 || directoryRevision == 0 || authorityEpoch == 0) {
                throw invalid("Invalid root group route");
            }
            return ReadRoute.newBuilder()
                    .setClusterIncarnation(ByteString.copyFrom(cluster))
                    .setGroupId(ByteString.copyFrom(group))
                    .setScopeId(ByteString.copyFrom(scope))
                    .setOwnerEpoch(ownerEpoch)
                    .setDirectoryRevision(directoryRevision)
                    .setAuthorityEpoch(authorityEpoch)
                    .build();
        }
    }
}
