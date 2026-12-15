package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.FileReadback;
import org.pangrova.protocol.http.FileStartRequest;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;

import java.util.HexFormat;
import java.util.Objects;

/** Immutable closed-file facts and response correlation for one original ordinary write. No storage authority. */
public final class TaskFileCustodyWire {
    // There are no rows, file bytes, grants or complete plans on this transport.
    public static final int MAX_BODY_BYTES = 16 * 1024;
    private final TaskFileCustodyRequest facts;
    private final ExactObjectRevision.Target target;

    /** Bind the closed file facts to the exact target in this retained task. */
    public TaskFileCustodyWire(TaskRequest original, TaskFileCustodyRequest.Role role,
            ExactObjectRevision.Target target, String fileSha256) {
        this(original, role, 0, target, fileSha256);
    }

    /** Bind one physical ordinal to the original admitted bounded roster. */
    public TaskFileCustodyWire(TaskRequest original, TaskFileCustodyRequest.Role role, int ordinal,
            ExactObjectRevision.Target target, String fileSha256) {
        this.target = Objects.requireNonNull(target);
        var issuance = LanceOrdinaryFilePlan.require(original);
        var inventory = LanceOrdinaryFilePlan.inventory(original);
        if (ordinal < 0 || (role != TaskFileCustodyRequest.Role.DATA && ordinal != 0)) {
            throw new IllegalArgumentException("File ordinal must belong to its original DATA roster");
        }
        final long maximum;
        final String uri;
        switch (role) {
            case DATA -> {
                maximum = issuance.getMaximumFileBytes();
                uri = LanceOrdinaryFilePlan.locations(issuance).get(ordinal);
            }
            case TRANSACTION, EMPTY_TRANSACTION -> {
                maximum = issuance.getMaximumTransactionBytes();
                uri = inventory.ordinaryTransaction().prefix() + "/transaction-" + fileSha256 + ".pb";
            }
            default -> throw new IllegalArgumentException("Missing original file role");
        }
        if (target.provider() != org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(uri)
                || target.sizeBytes() <= 0
                || target.sizeBytes() > maximum
                || !java.net.URI.create(uri).getRawPath().equals("/" + target.objectKey())) {
            throw new IllegalArgumentException("Closed file does not match the original target");
        }
        facts = TaskFileCustodyRequest.newBuilder().setRole(role).setDataOrdinal(ordinal)
                .setTaskId(original.getAttempt().getTaskId())
                .setOriginalSealSha256(ProtocolChecksums.sha256(
                        CanonicalTaskAdmissionSeals.create(original).toByteArray()).getDigest())
                .setFileBytes(target.sizeBytes()).setFileSha256(digest(fileSha256)).build();
    }

    /** Request the original durable slot state or its one-time write permission. */
    public TaskFileCustodyRequest start() {
        return facts.toBuilder().setStart(FileStartRequest.getDefaultInstance()).build();
    }

    /** Attach the original provider response to the closed file. */
    public TaskFileCustodyRequest acknowledge(ExactObjectRevision version) {
        requireTarget(version);
        return facts.toBuilder().setAcknowledge(ObjectRevisionCodec.encode(version)).build();
    }

    /** Confirm a separate exact-version read of the previously acknowledged bytes. */
    public TaskFileCustodyRequest confirm(ExactObjectRevision version, String observedSha256) {
        requireTarget(version);
        var observed = digest(observedSha256);
        if (!facts.getFileSha256().equals(observed)) {
            throw new IllegalArgumentException("Independent readback differs from the closed file");
        }
        return facts.toBuilder().setConfirm(FileReadback.newBuilder()
                .setRevision(ObjectRevisionCodec.encode(version)).setReadSha256(observed)).build();
    }

    /** A retained STARTED result never becomes another PUT permission. */
    public TaskFileCustodyReply requireReply(TaskFileCustodyRequest request, TaskFileCustodyReply reply) {
        if (!request.toBuilder().clearOperation().build().equals(facts)
                || !reply.getUnknownFields().asMap().isEmpty()
                || !ProtocolChecksums.sha256(request.toByteArray()).getDigest().equals(reply.getRequestSha256())) {
            throw new IllegalArgumentException("File custody reply does not match this original request");
        }
        boolean valid = switch (reply.getOutcomeCase()) {
            case PUT_ONCE -> request.hasStart() && reply.getPutOnce().getUnknownFields().asMap().isEmpty()
                    && reply.getPutOnce().getScopeSha256().equals(digest(target.scopeSha256()))
                    && reply.getPutOnce().getObjectKey().equals(target.objectKey());
            case UNCERTAIN -> request.hasStart() && reply.getUncertain().getUnknownFields().asMap().isEmpty();
            case ACKNOWLEDGED -> (request.hasStart() || request.hasAcknowledge()
                    && request.getAcknowledge().equals(reply.getAcknowledged()))
                    && matchesTarget(ObjectRevisionCodec.decode(reply.getAcknowledged()));
            case VERIFIED -> (request.hasStart() || request.hasConfirm()
                    && request.getConfirm().getRevision().equals(reply.getVerified()))
                    && matchesTarget(ObjectRevisionCodec.decode(reply.getVerified()));
            default -> false;
        };
        if (!valid) throw new IllegalArgumentException("Unexpected receipt for this file operation");
        return reply;
    }

    private void requireTarget(ExactObjectRevision version) {
        if (!matchesTarget(version)) throw new IllegalArgumentException("Version is not the original target");
    }

    private boolean matchesTarget(ExactObjectRevision version) {
        return target.acknowledged(version.versionId()).equals(version);
    }

    private static ByteString digest(String value) {
        if (!Sha256Digests.isSha256Hex(value)) throw new IllegalArgumentException("Expected SHA-256");
        return ByteString.copyFrom(HexFormat.of().parseHex(value));
    }
}
