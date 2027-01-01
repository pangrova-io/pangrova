package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Applied;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Missing;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.MutationOutcome;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.ReadResult;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Rejected;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadFileRegistryRequest;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.protocol.meta.v1.StageImportHead;
import org.pangrova.protocol.meta.v1.StageImportChild;
import org.pangrova.protocol.meta.v1.StageImportLookup;
import org.pangrova.protocol.meta.v1.StageImportIntake;
import org.pangrova.protocol.meta.v1.StageImportObservation;
import org.pangrova.protocol.meta.v1.StageImportCopyProgress;
import org.pangrova.protocol.meta.v1.StageImportOwned;
import org.pangrova.protocol.meta.v1.StageImportPoll;
import org.pangrova.protocol.meta.v1.StageImportQuery;
import org.pangrova.protocol.meta.v1.StageImportTarget;
import org.pangrova.protocol.meta.v1.StageImportWork;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Request journal on the FILE route. Provider work requires separate execution ownership. */
@Internal
public final class StageImportAuthorityClient {
    public static final int MAX_SUBMISSION = 48 * 1024;
    private static final int MAX_HEAD_BYTES = 4096;
    private static final int MAX_ORIGINAL = 8192;
    private static final int MAX_RESULT = 12 * 1024;
    private static final int HASH_SIZE = 32;
    private static final int INTAKE_ACTION = 15;
    private static final int MAX_SOURCES = 4096;
    private static final byte[] DOMAIN = ascii("PANGROVA-STAGE-IMPORT-V17\0");
    private final FileRegistryAuthorityClient authority;
    private final ReadRoute route;

    StageImportAuthorityClient(FileRegistryAuthorityClient authority, ReadRoute route) {
        this.authority = authority;
        this.route = route;
    }

    /** Immutable HEAD evidence. A missing version is retained only on a rejected observation. */
    public record Head(String version, String etag, long size) {
        public Head {
            if (size < 0 || version != null && (version.isBlank() || version.equals("null"))) {
                throw invalid("Invalid Stage HEAD");
            }
            etag = Objects.requireNonNullElse(etag, "");
        }

        static Head from(StageImportHead head) {
            if (!head.hasSizeBytes()) throw invalid("Missing Stage HEAD size");
            return new Head(head.hasImmutableVersion() ? head.getImmutableVersion() : null,
                    head.getEtag(), head.getSizeBytes());
        }

        private static void write(DataOutputStream out, String text) throws IOException {
            if (text == null || text.isEmpty()) {
                out.writeShort(0);
                return;
            }
            SourceCatalogIntentCodec.text(out, text, MAX_HEAD_BYTES);
        }

        void write(DataOutputStream out) throws IOException {
            write(out, version);
            write(out, etag);
            out.writeLong(size);
        }
    }

    /** The selected parent must belong to this enrolled process. */
    public record Owner(String coordinator, String incarnation, long fence) {
        public Owner {
            if (coordinator.isBlank() || incarnation.isBlank() || fence <= 0) throw invalid("Invalid Stage owner");
        }

        private void requireCurrent(SourceCoordinatorActor actor) {
            if (!actor.coordinatorId().equals(coordinator) || !actor.coordinatorIncarnation().equals(incarnation)) {
                throw invalid("Stage parent belongs to another Coordinator");
            }
        }
    }

    public enum Step {
        OBSERVE(1), REJECT(2), SEAL(3), ABORT_CANCELLED(4), DEFER(5);

        private final int tag;

        Step(int tag) { this.tag = tag; }
    }

    /** A private page projection. The capability is absent until a Worker verifies the exact object. */
    public record Copy(int ordinal, ByteString content, ByteString capability) {
        public Copy {
            if (ordinal < 0 || ordinal >= MAX_SOURCES || content.size() != HASH_SIZE
                    || capability != null && capability.size() != HASH_SIZE) {
                throw invalid("Invalid Stage proof");
            }
            content = MetaWireCodec.snapshot(content);
            if (capability != null) capability = MetaWireCodec.snapshot(capability);
        }
    }

    public record Transfer(int ordinal, String uploadId) {}

    public record Publication(StageImportChild child, boolean stopped, Transfer transfer,
            List<StageImportCopyProgress> progress, StageImportIntake intake, Instant observed, ByteString frozen,
            ByteString originalFrozenRead, boolean originalFrozenReadLive) {
        public Publication(StageImportChild child, boolean stopped, Transfer transfer,
                List<StageImportCopyProgress> progress, StageImportIntake intake, Instant observed, ByteString frozen) {
            this(child, stopped, transfer, progress, intake, observed, frozen, ByteString.EMPTY, false);
        }
        public Publication(StageImportChild child, boolean stopped, Transfer transfer,
                List<StageImportCopyProgress> progress, StageImportIntake intake, Instant observed) {
            this(child, stopped, transfer, progress, intake, observed, ByteString.EMPTY);
        }

        public Publication {
            frozen = MetaWireCodec.snapshot(frozen);
            originalFrozenRead = MetaWireCodec.snapshot(originalFrozenRead);
            if (originalFrozenReadLive && originalFrozenRead.isEmpty() || originalFrozenRead.size() > 72 * 1024 || !originalFrozenRead.isEmpty() && frozen.isEmpty()) {
                throw invalid("Invalid original frozen read observation");
            }
            if (frozen.size() > 48 * 1024 || !frozen.isEmpty() && (child == null || transfer != null)) {
                throw invalid("Invalid Stage freeze");
            }
            progress = List.copyOf(progress);
            if (child != null && (!child.hasStarted() || !child.hasBaseVersion()
                    || child.getBaseVersion() < 0 || child.getSqlSha256().size() != HASH_SIZE
                    || child.getRowsSha256().size() != HASH_SIZE
                    || child.getPublished() && (!child.getStarted() || stopped))) {
                throw invalid("Incomplete Stage child");
            }
        }
    }

    /** Cancellation compares this row revision, never the unrelated current read cut. */
    public record Stored(ByteString original, long revision, boolean cancelRequested,
            List<Head> discovered, Head rejected, Instant sealedAt, boolean aborted, String openTask,
            ByteString joinedSources, Optional<List<Copy>> copies, Publication publication) {
        public Stored {
            if (revision <= 0) throw invalid("Missing Stage import revision");
            original = checked(original);
            discovered = List.copyOf(discovered);
            copies = copies.map(List::copyOf);
            joinedSources = MetaWireCodec.snapshot(joinedSources);
            validateRoster(copies, sealedAt, discovered.size(), joinedSources);
            if (discovered.size() > MAX_SOURCES || discovered.stream().anyMatch(head -> head.version() == null)
                    || openTask != null && (sealedAt == null || openTask.isBlank())
                    || rejected != null && (!aborted || cancelRequested)
                    || aborted && (sealedAt != null || !cancelRequested && rejected == null)) {
                throw invalid("Inconsistent Stage job");
            }
        }
    }

    private static void validateRoster(Optional<List<Copy>> copies, Instant sealedAt, int discovered,
            ByteString joinedSources) {
        int previous = -1;
        for (var entry : copies.orElse(List.of())) {
            if (sealedAt == null || entry.ordinal() <= previous || entry.ordinal() >= discovered) {
                throw invalid("Invalid Stage copy order");
            }
            previous = entry.ordinal();
        }
        int bits = java.util.BitSet.valueOf(joinedSources.asReadOnlyByteBuffer()).length();
        if (bits > discovered || bits > 0 && sealedAt == null
                || !joinedSources.isEmpty() && joinedSources.byteAt(joinedSources.size() - 1) == 0) {
            throw invalid("Invalid Stage source confirmations");
        }
    }

    private static ByteString checked(ByteString original) {
        if (original.isEmpty() || original.size() > MAX_SUBMISSION) throw invalid("Invalid Stage request size");
        return MetaWireCodec.snapshot(original);
    }

    /** Submit a registered business command on this original selected Stage driver. */
    public MutationOutcome<Long> submit(MetadataConfirmedWriteRequest.StageSubmission request,
            MetaCallDeadline workflow) {
        return Objects.requireNonNull(request).submitOn(this, workflow);
    }

    /** Resolve a missing acknowledgement only by its original command, with no redispatch. */
    MutationOutcome<Long> submit(SourceCoordinatorActor actor, ByteString original,
            Instant deadline, MetaCallDeadline workflow) {
        return commit(actor, checked(original), 0, ByteString.EMPTY, deadline, workflow);
    }

    public MutationOutcome<Long> cancel(SourceCoordinatorActor actor, Stored current,
            Instant deadline, MetaCallDeadline workflow) {
        if (current.cancelRequested()) throw invalid("Stage cancellation already recorded");
        return commit(actor, current.original(), current.revision(), ByteString.EMPTY, deadline, workflow);
    }

    /** A fenced exact transition consumes the observed row and updates its queue index atomically. */
    public MutationOutcome<Long> advance(SourceCoordinatorActor actor, Owner owner, Stored current, Step step,
            Head observation, Instant deadline, MetaCallDeadline workflow) {
        return advance(actor, owner, current.original(), current.revision(), current.discovered().size(),
                step, observation, deadline, workflow);
    }

    public record Discovery(ByteString original, long revision, boolean cancelled, int ordinal, boolean settled) {
        public Discovery {
            original = checked(original);
            if (revision <= 0 || ordinal < 0 || ordinal > MAX_SOURCES) {
                throw invalid("Missing Stage discovery position");
            }
        }
    }

    public MutationOutcome<Long> checkpoint(SourceCoordinatorActor actor, Owner owner, Discovery cursor, Step step,
            Head observation, Instant deadline, MetaCallDeadline workflow) {
        if (cursor.cancelled() || cursor.settled() || step != Step.OBSERVE && step != Step.REJECT) {
            throw invalid("Stage discovery is no longer current");
        }
        return advance(actor, owner, cursor.original(), cursor.revision(), cursor.ordinal(),
                step, observation, deadline, workflow);
    }

    private MutationOutcome<Long> advance(SourceCoordinatorActor actor, Owner owner, ByteString original,
            long revision, int ordinal, Step step, Head observation, Instant deadline, MetaCallDeadline workflow) {
        owner.requireCurrent(actor);
        if ((step == Step.OBSERVE || step == Step.REJECT) != (observation != null)) {
            throw invalid("Missing or unexpected Stage HEAD");
        }
        byte[] change = encode(out -> {
            out.writeLong(owner.fence());
            out.writeByte(step.tag);
            if (observation != null) {
                out.writeShort(ordinal);
                observation.write(out);
            }
        });
        return commit(actor, original, revision, ByteString.copyFrom(change), deadline, workflow);
    }

    public enum TicketStep {
        ISSUE(6, 0), REDEEM(7, 0), JOIN(8, 1), DRAIN(8, 2), RECORD(9, 0), TRANSFER(10, 0), EXACT(17, 0);

        private final int tag;
        private final int completion;

        TicketStep(int tag, int completion) {
            this.tag = tag;
            this.completion = completion;
        }
    }

    /** The original is a private preparation seal, never a SQL task or an HTTP bearer. */
    public MutationOutcome<Long> ticket(SourceCoordinatorActor actor, Owner owner, Stored current,
            TicketStep step, ByteString preparation, ByteString evidence, Instant deadline, MetaCallDeadline workflow) {
        owner.requireCurrent(actor);
        if (current.sealedAt() == null || preparation.isEmpty() || preparation.size() > MAX_ORIGINAL) {
            throw invalid("Invalid Stage preparation");
        }
        byte[] change = encode(out -> {
            out.writeLong(owner.fence());
            out.writeByte(step.tag);
            frame(out, preparation.toByteArray());
            writeEvidence(out, step, evidence);
        });
        return commit(actor, current.original(), current.revision(), ByteString.copyFrom(change), deadline, workflow);
    }

    private static void writeEvidence(DataOutputStream out, TicketStep step, ByteString evidence) throws IOException {
        if (step == TicketStep.TRANSFER || step == TicketStep.EXACT) {
            if (evidence.isEmpty() || evidence.size() > MAX_RESULT) throw invalid("Invalid Stage transfer");
            evidence.writeTo(out);
        } else if (step == TicketStep.RECORD) {
            int flag = HASH_SIZE * 2;
            if (evidence.size() <= flag || evidence.byteAt(flag) != 0 && evidence.byteAt(flag) != 1
                    || evidence.size() != flag + 1 + HASH_SIZE * evidence.byteAt(flag)) {
                throw invalid("Expected a Stage copy proof");
            }
            evidence.writeTo(out);
        } else if (step.completion == 0) {
            if (evidence.size() != HASH_SIZE) throw invalid("Expected a Stage ticket digest");
            evidence.writeTo(out);
        } else {
            if (evidence.isEmpty() || evidence.size() > MAX_RESULT) throw invalid("Invalid Stage receipt");
            out.writeByte(step.completion);
            frame(out, evidence.toByteArray());
        }
    }

    /** A draft may grow only by the next canonical page under the same original commitment. */
    public MutationOutcome<Long> intake(SourceCoordinatorActor actor, ByteString original, long expected,
            int total, ByteString digest, Instant deadline, MetaCallDeadline workflow) {
        if (total < 1 || total > MAX_SOURCES || digest.size() != HASH_SIZE) throw invalid("Invalid Stage draft");
        byte[] change = encode(out -> {
            out.writeLong(0);
            out.writeByte(INTAKE_ACTION);
            out.writeShort(total);
            digest.writeTo(out);
        });
        return commit(actor, checked(original), expected, ByteString.copyFrom(change), deadline, workflow);
    }

    public MutationOutcome<Long> activate(SourceCoordinatorActor actor, Stored row, Instant deadline,
            MetaCallDeadline workflow) {
        if (row.publication().intake() == null) throw invalid("Missing Stage draft");
        return commit(actor, row.original(), row.revision(), ByteString.copyFrom(
                ByteBuffer.allocate(9).putLong(0).put((byte) 16).array()), deadline, workflow);
    }

    public MutationOutcome<Long> expire(SourceCoordinatorActor actor, UUID id, Instant deadline,
            MetaCallDeadline workflow) {
        // The wire tag selects expiration by ID, not a CAS against a caller-supplied row revision.
        byte[] body = encode(out -> {
            actor.write(out);
            out.writeLong(-1L);
            out.writeShort(0);
            out.writeLong(id.getMostSignificantBits());
            out.writeLong(id.getLeastSignificantBits());
        });
        return commit(body, 0, deadline, workflow);
    }

    public enum Phase {
        BIND(11), START(12), PUBLISH(13), STOP(14), FREEZE(18), RETIRE(19), FROZEN_READ(20), NATIVE_CLAIM(21),
        AUTHORIZE_NATIVE(22);
        private final int tag;

        Phase(int tag) { this.tag = tag; }
    }

    /** The parent controls a frozen child. A committed receipt must also match the original Lance journal. */
    public MutationOutcome<Long> publication(SourceCoordinatorActor actor, Owner owner, Stored current,
            Phase phase, ByteString evidence, Instant deadline, MetaCallDeadline workflow) {
        owner.requireCurrent(actor);
        if (current.sealedAt() == null || evidence.size() > (phase == Phase.FROZEN_READ ? 72 * 1024 : phase == Phase.FREEZE ? 48 * 1024 : phase == Phase.NATIVE_CLAIM ? 2048 : MAX_RESULT)
                || phase == Phase.AUTHORIZE_NATIVE && evidence.size() != HASH_SIZE
                || (phase == Phase.START || phase == Phase.STOP) != evidence.isEmpty()) {
            throw invalid("Invalid Stage publication request");
        }
        byte[] change = encode(out -> {
            out.writeLong(owner.fence());
            out.writeByte(phase.tag);
            evidence.writeTo(out);
        });
        return commit(actor, current.original(), current.revision(), ByteString.copyFrom(change), deadline, workflow);
    }

    private MutationOutcome<Long> commit(SourceCoordinatorActor actor, ByteString original,
            long expected, ByteString change, Instant deadline, MetaCallDeadline workflow) {
        byte[] body = encode(out -> {
            actor.write(out);
            out.writeLong(change.isEmpty() ? expected : expected | Long.MIN_VALUE);
            frame(out, original.toByteArray());
            change.writeTo(out);
        });
        return commit(body, expected, deadline, workflow);
    }

    private MutationOutcome<Long> commit(byte[] body, long previousRevision, Instant deadline,
            MetaCallDeadline workflow) {
        var encoded = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_STAGE_IMPORT_VALUE,
                SourceFileRegistryIntentCodec.newOperationId(), body, deadline);
        var request = SourceAuthorityChecks.original(route, encoded.operationId(), encoded.intentSha256(), deadline)
                .setStageImport(encoded.envelope()).build();
        return authority.mutate(request, workflow, receipt -> {
            if (!receipt.getStageImportSha256().equals(ByteString.copyFrom(hash(DOMAIN, body)))
                    || receipt.getAppliedRevision() <= previousRevision) {
                throw invalid("Stage import receipt differs from the original change");
            }
            return new Applied<>(receipt.getAppliedRevision(), true);
        });
    }

    /** Only the registered Worker callback supplies the identity for CLAIM and CLOSE. */
    public record Reader(UUID event, String admissionSha256, long offset, int size,
            String worker, String domain, String incarnation) {}

    public record Issuance(long timestamp, String host, int http, int tls, String inventorySha256, ByteString seal) {}

    public enum ReadAction { ISSUE, CLAIM, CLOSE, STOP_BEFORE_GRANT }

    /** Append independent FILE control evidence using the original Stage receipt route. */
    public MutationOutcome<Long> reader(SourceCoordinatorActor actor, Reader reader, ReadAction action,
            Issuance issuance, Instant deadline, MetaCallDeadline workflow) {
        if ((action == ReadAction.ISSUE) != (issuance != null) || reader.size() < 1 || reader.size() > 1024 * 1024
                || reader.offset() < 0 || reader.offset() > Long.MAX_VALUE - reader.size()) {
            throw invalid("Invalid retained Stage window");
        }
        var body = encode(out -> {
            actor.write(out);
            out.writeLong(-1L);
            out.writeShort(4);
            out.writeLong(reader.event().getMostSignificantBits());
            out.writeLong(reader.event().getLeastSignificantBits());
            out.write(digestBytes(reader.admissionSha256()));
            out.writeLong(reader.offset());
            out.writeInt(reader.size());
            text(out, reader.worker(), 512);
            text(out, reader.domain(), 36);
            text(out, reader.incarnation(), 36);
            out.writeByte(switch (action) {
                case ISSUE -> 1;
                case CLAIM -> 2;
                case CLOSE -> 3;
                case STOP_BEFORE_GRANT -> 4;
            });
            if (issuance != null) {
                if (issuance.timestamp() <= 0 || issuance.http() <= 0 || issuance.http() > 65535
                        || issuance.tls() <= 0 || issuance.tls() > 65535 || issuance.seal().isEmpty()
                        || issuance.seal().size() > 65536) throw invalid("Invalid retained Stage issuance");
                out.writeLong(issuance.timestamp());
                text(out, issuance.host(), 1024);
                out.writeShort(issuance.http());
                out.writeShort(issuance.tls());
                out.write(digestBytes(issuance.inventorySha256()));
                out.writeInt(issuance.seal().size());
                issuance.seal().writeTo(out);
            }
        });
        return commit(body, 0, deadline, workflow);
    }

    /** Row witness is optional only when SQL names the original publication without a physical route. */
    public record Member(String locatorSha256, String contentSha256, long bytes, String mimeType) {
        private byte[] digest() {
            if (bytes < 0) throw invalid("Negative Stage member size");
            return hash(ascii("PANGROVA-STAGE-FILE-MEMBER-V17\0"), encode(out -> {
                out.write(digestBytes(locatorSha256));
                out.write(digestBytes(contentSha256));
                out.writeLong(bytes);
                text(out, mimeType, 255);
            }));
        }
    }

    public record Retained(String execution, Owner owner, SourcePublicationIntentCodec.SourceIdentity source,
            long version, String fingerprint, String manifest, String schema, long manifestBytes,
            String field, UUID publication, Optional<Member> expected) {
        byte[] command(SourceCoordinatorActor actor) {
            owner.requireCurrent(actor);
            if (version <= 0 || manifestBytes <= 0 || manifestBytes > 256L * 1024 * 1024) {
                throw invalid("Invalid retained Stage version");
            }
            return encode(out -> {
                actor.write(out);
                out.writeLong(-1L);
                out.writeShort(3);
                text(out, execution, 1024);
                out.writeLong(owner.fence());
                SourcePublicationIntentCodec.writeSourceIdentity(out, source);
                out.writeLong(version);
                out.write(digestBytes(fingerprint));
                out.write(digestBytes(manifest));
                out.write(digestBytes(schema));
                out.writeLong(manifestBytes);
                text(out, field, 1024);
                out.writeLong(publication.getMostSignificantBits());
                out.writeLong(publication.getLeastSignificantBits());
                out.writeBoolean(expected.isPresent());
                if (expected.isPresent()) out.write(expected.orElseThrow().digest());
            });
        }
    }

    /** A read must still prove the original live hold. Only the pin operation may create one. */
    public ReadResult<org.pangrova.protocol.meta.v1.RetainedStageObservation> retained(SourceCoordinatorActor actor,
            Retained selected, boolean pin, Instant deadline, MetaCallDeadline workflow) {
        var body = selected.command(actor);
        if (pin && commit(body, 0, deadline, workflow) instanceof FileRegistryAuthorityClient.Refused<Long> refused) {
            return new Rejected<>(refused.reason());
        }
        var request = ReadFileRegistryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setRetainedStage(ByteString.copyFrom(body)).build();
        var response = authority.read(request, deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        if (!response.hasRetainedStage()) throw invalid("Missing retained Stage hold");
        var root = response.getRetainedStage();
        authority.requireCut(root.getCut(), deadline);
        if (!root.getRequestSha256().equals(ByteString.copyFrom(hash(DOMAIN, body)))
                || !root.hasSizeBytes() || root.getSizeBytes() < 0 || root.getBackendSha256().size() != HASH_SIZE
                || root.getContentSha256().size() != HASH_SIZE || root.getLocator().isBlank()
                || root.getLocator().length() > 512 || root.getMimeType().isBlank() || root.getMimeType().length() > 255
                || root.getObjectKey().isBlank() || root.getVersionId().isBlank()) {
            throw invalid("Changed retained Stage hold");
        }
        return new Found<>(root);
    }

    /** Read the original under current tenant, FILE, profile, table and ACL authority. */
    public ReadResult<Stored> find(UUID id, String tenant, String principal, Instant deadline,
            MetaCallDeadline workflow) {
        var bytes = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
        var query = StageImportQuery.newBuilder().setTenant(tenant).setPrincipal(principal)
                .setImportId(ByteString.copyFrom(bytes.array()));
        var request = ReadFileRegistryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setStageImport(query).build();
        return read(request, deadline, workflow);
    }

    /** The server checks the current execution anchor and the submitting subject in one view. */
    public ReadResult<Stored> owned(UUID id, SourceCoordinatorActor actor, Owner owner,
            Instant deadline, MetaCallDeadline workflow) {
        return read(ownedRequest(id, actor, owner, null, null, deadline), deadline, workflow);
    }

    /** Read only the position for the next HEAD. No prior HEAD or physical preparation may be returned. */
    public ReadResult<Discovery> discovery(UUID id, SourceCoordinatorActor actor, Owner owner,
            Instant deadline, MetaCallDeadline workflow) {
        var request = ownedRequest(id, actor, owner, null, null, deadline).toBuilder();
        request.getStageWorkBuilder().getOwnedBuilder().setDiscoveryOnly(true);
        var response = authority.read(request.build(), deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        if (!response.hasStageImport()) throw invalid("Missing Stage discovery evidence");
        var value = response.getStageImport();
        authority.requireCut(value.getCut(), deadline);
        if (value.hasExactOrdinal() || !value.getExactPublication().isEmpty()
                || !value.hasDiscoveryCount() || !value.hasCancelRequested()
                || value.getRevision() > value.getCut().getApplied().getIndex()
                || value.hasCopies() || value.hasIntake() || value.hasOpenPreparation()
                || !value.getOriginalPreparation().isEmpty() || value.getDiscoveredCount() != 0
                || value.hasChild() || value.hasRejected() || !value.getJoinedSources().isEmpty()
                || value.getProgressCount() != 0 || value.hasStopped()
                || value.hasSealedAt() && value.getAborted()) {
            throw invalid("Invalid Stage discovery observation");
        }
        return new Found<>(new Discovery(value.getCanonicalSubmission(), value.getRevision(),
                value.getCancelRequested(), value.getDiscoveryCount(), value.hasSealedAt() || value.getAborted()));
    }

    private ReadFileRegistryRequest ownedRequest(UUID id, SourceCoordinatorActor actor, Owner owner,
            String taskId, ByteString nonceDigest, Instant deadline) {
        owner.requireCurrent(actor);
        var bytes = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
        var selection = StageImportOwned.newBuilder().setImportId(ByteString.copyFrom(bytes.array()))
                .setOwnerId(owner.coordinator()).setOwnerIncarnation(owner.incarnation()).setFence(owner.fence());
        if (taskId != null) selection.setPreparationTaskId(taskId);
        if (nonceDigest != null) {
            if (nonceDigest.size() != HASH_SIZE) throw invalid("Expected a Stage ticket digest");
            selection.setRedeemedNonceSha256(nonceDigest);
        }
        return ReadFileRegistryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setStageWork(StageImportWork.newBuilder().setOwned(selection)).build();
    }

    public ReadResult<Optional<Integer>> candidate(UUID id, SourceCoordinatorActor actor, Owner owner,
            Stored current, UUID publication, Instant deadline, MetaCallDeadline workflow) {
        var request = ownedRequest(id, actor, owner, null, null, deadline).toBuilder();
        var bytes = ByteBuffer.allocate(16).putLong(publication.getMostSignificantBits())
                .putLong(publication.getLeastSignificantBits());
        request.getStageWorkBuilder().getOwnedBuilder().setExactCandidate(ByteString.copyFrom(bytes.array()));
        var response = authority.read(request.build(), deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        if (!response.hasStageImport()) throw invalid("Missing Stage candidate observation");
        var value = response.getStageImport();
        authority.requireCut(value.getCut(), deadline);
        if (value.getRevision() != current.revision() || value.getRevision() > value.getCut().getApplied().getIndex()
                || value.hasExactOrdinal() && (value.getExactOrdinal() < 0
                || value.getExactOrdinal() >= current.discovered().size())
                || !value.getExactPublication().isEmpty() || !value.getOriginalPreparation().isEmpty()
                || !value.getCanonicalSubmission().isEmpty() || value.getDiscoveredCount() != 0
                || !value.getOriginalJoinedResult().isEmpty()) throw invalid("Changed Stage candidate");
        return new Found<>(value.hasExactOrdinal() ? Optional.of(value.getExactOrdinal()) : Optional.empty());
    }

    /** A reservation read is valid only at the same revision as the owned manifest. */
    public ReadResult<ByteString> exact(UUID id, SourceCoordinatorActor actor, Owner owner, Stored current,
            int ordinal, Integer after, Instant deadline, MetaCallDeadline workflow) {
        if (ordinal < 0 || ordinal >= current.discovered().size() || current.sealedAt() == null
                || after != null && (after < 0 || after >= 10_000)) throw invalid("Invalid Stage reservation");
        var request = ownedRequest(id, actor, owner, null, null, deadline).toBuilder();
        var selection = request.getStageWorkBuilder().getOwnedBuilder().setExactOrdinal(ordinal);
        if (after != null) selection.setExactAfterPart(after);
        var response = authority.read(request.build(), deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        if (!response.hasStageImport()) throw invalid("Missing Stage reservation");
        var value = response.getStageImport();
        authority.requireCut(value.getCut(), deadline);
        var body = value.getExactPublication();
        if (value.getRevision() != current.revision() || value.getRevision() > value.getCut().getApplied().getIndex()
                || !value.hasExactOrdinal() || value.getExactOrdinal() != ordinal || body.isEmpty()
                || body.size() > 64 * 1024 || !value.getCanonicalSubmission().isEmpty()
                || value.hasDiscoveryCount() || value.hasCopies() || value.hasChild()
                || value.getDiscoveredCount() != 0 || !value.getOriginalPreparation().isEmpty()) {
            throw invalid("Changed Stage reservation");
        }
        return new Found<>(MetaWireCodec.snapshot(body));
    }

    /** Only an exact original authorizes drain. A missing response never implies closure. */
    public ReadResult<ByteString> preparation(UUID id, SourceCoordinatorActor actor, Owner owner,
            Stored current, String taskId, ByteString nonceDigest, Instant deadline, MetaCallDeadline workflow) {
        var read = preparation(id, actor, owner, current, taskId, nonceDigest, false, deadline, workflow);
        if (read instanceof Rejected<Preparation> rejected) return new Rejected<>(rejected.reason());
        return new Found<>(((Found<Preparation>) read).value().original());
    }

    public record Preparation(ByteString original, ByteString result) {}

    public ReadResult<Preparation> joined(UUID id, SourceCoordinatorActor actor, Owner owner, Stored current,
            String taskId, Instant deadline, MetaCallDeadline workflow) {
        return preparation(id, actor, owner, current, taskId, null, true, deadline, workflow);
    }

    private ReadResult<Preparation> preparation(UUID id, SourceCoordinatorActor actor, Owner owner, Stored current,
            String taskId, ByteString nonceDigest, boolean joined, Instant deadline, MetaCallDeadline workflow) {
        var draft = ownedRequest(id, actor, owner, Objects.requireNonNull(taskId), nonceDigest, deadline).toBuilder();
        draft.getStageWorkBuilder().getOwnedBuilder().setJoinedResultOnly(joined);
        var request = draft.build();
        var response = authority.read(request, deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        if (!response.hasStageImport()) throw invalid("Missing Stage preparation");
        var value = response.getStageImport();
        authority.requireCut(value.getCut(), deadline);
        if (!current.original().equals(value.getCanonicalSubmission()) || value.getRevision() < current.revision()
                || value.getRevision() > value.getCut().getApplied().getIndex()
                || value.getOriginalPreparation().isEmpty() || value.getOriginalPreparation().size() > MAX_ORIGINAL) {
            throw invalid("Invalid Stage preparation observation");
        }
        if (value.getOriginalJoinedResult().isEmpty() == joined
                || value.getOriginalJoinedResult().size() > MAX_RESULT) throw invalid("Invalid Stage join result");
        return new Found<>(new Preparation(MetaWireCodec.snapshot(value.getOriginalPreparation()),
                MetaWireCodec.snapshot(value.getOriginalJoinedResult())));
    }

    private ReadResult<Stored> read(ReadFileRegistryRequest request, Instant deadline, MetaCallDeadline workflow) {
        var response = authority.read(request, deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        if (response.hasMissing()) {
            authority.requireCut(response.getMissing().getCut(), deadline);
            return new Missing<>();
        }
        if (!response.hasStageImport()) throw invalid("Wrong Stage import result");
        var value = response.getStageImport();
        authority.requireCut(value.getCut(), deadline);
        if (value.hasExactOrdinal() || !value.getExactPublication().isEmpty()
                || value.hasDiscoveryCount() || !value.hasCancelRequested() || !value.getOriginalPreparation().isEmpty()
                || request.getStageWork().hasOwned() != value.hasCopies()
                || value.getCopies().getEntriesCount() > MAX_SOURCES
                || value.getRevision() > value.getCut().getApplied().getIndex()) {
            throw invalid("Incomplete Stage import observation");
        }
        return new Found<>(stored(value));
    }

    private static Stored stored(StageImportObservation value) {
        var entries = value.getCopies().getEntriesList().stream().map(item -> {
            if (!item.hasOrdinal()) throw invalid("Missing Stage copy ordinal");
            return new Copy(item.getOrdinal(), item.getContentSha256(),
                    item.hasCapabilitySha256() ? item.getCapabilitySha256() : null);
        }).toList();
        var publication = publication(value);
        return new Stored(value.getCanonicalSubmission(), value.getRevision(), value.getCancelRequested(),
                value.getDiscoveredList().stream().map(Head::from).toList(),
                value.hasRejected() ? Head.from(value.getRejected()) : null,
                value.hasSealedAt() ? MetaWireCodec.decodeInstant(value.getSealedAt()) : null, value.getAborted(),
                value.hasOpenPreparation() ? value.getOpenPreparation() : null, value.getJoinedSources(),
                value.hasCopies() ? Optional.of(entries) : Optional.empty(), publication);
    }

    private static Publication publication(StageImportObservation value) {
        var roster = value.getCopies();
        if (roster.hasPendingOrdinal() != roster.hasPendingUpload()
                || value.hasCopies() && value.getProgressCount() != 0
                || value.hasChild() && value.getChild().hasWriteState() != value.hasCopies()
                || value.getProgressCount() > value.getDiscoveredCount()) throw invalid("Invalid Stage roster");
        var transfer = roster.hasPendingUpload() ? new Transfer(roster.getPendingOrdinal(), roster.getPendingUpload())
                : null;
        return new Publication(value.hasChild() ? value.getChild() : null, value.getStopped(), transfer,
                value.getProgressList(), value.hasIntake() ? value.getIntake() : null,
                MetaWireCodec.decodeInstant(value.getCut().getObservedAt()), roster.getFrozenExactRows(),
                value.getOriginalFrozenRead(), value.getOriginalFrozenReadLive());
    }

    /** The physical source identifier is opaque and distinct from the generation-bound logical UUID. */
    public record Destination(String tenant, String principal, long authorizationRevision, String catalog,
            String catalogIncarnation, long catalogRevision, String schema, String table, UUID tableId,
            String physicalId, String datasetUri) {
        StageImportTarget message() {
            var bytes = ByteBuffer.allocate(16).putLong(tableId.getMostSignificantBits())
                    .putLong(tableId.getLeastSignificantBits());
            return StageImportTarget.newBuilder().setTenant(tenant).setPrincipal(principal)
                    .setAuthorizationRevision(authorizationRevision).setCatalog(catalog)
                    .setIncarnation(catalogIncarnation).setCatalogRevision(catalogRevision)
                    .setSchema(schema).setTable(table).setTableUuid(ByteString.copyFrom(bytes.array()))
                    .setPhysicalId(physicalId).setDatasetUri(datasetUri).build();
        }
    }

    public record Located(Destination target, Instant observed, long revision) {}

    /** Resolves only a current authorized table in the selected tenant and ACL revision. */
    public ReadResult<Located> locate(UUID id, String tenant, String principal, long revision,
            Instant deadline, MetaCallDeadline workflow) {
        var bytes = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
        var lookup = StageImportLookup.newBuilder().setTenant(tenant).setPrincipal(principal)
                .setAuthorizationRevision(revision).setTableUuid(ByteString.copyFrom(bytes.array())).build();
        var request = ReadFileRegistryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setStageWork(StageImportWork.newBuilder().setLookup(lookup)).build();
        var response = authority.read(request, deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        if (!response.hasStageBase()) throw invalid("Missing Stage table");
        var base = response.getStageBase();
        authority.requireCut(base.getCut(), deadline);
        var t = base.getTarget();
        if (!base.hasCurrentVersion() || base.getCurrentVersion() < 0 || !tenant.equals(t.getTenant())
                || !principal.equals(t.getPrincipal()) || revision != t.getAuthorizationRevision()
                || !lookup.getTableUuid().equals(t.getTableUuid()) || t.getCatalogRevision() <= 0
                || t.getDatasetUri().isBlank() || t.getPhysicalId().isBlank()) throw invalid("Stage target changed");
        var target = new Destination(tenant, principal, revision, t.getCatalog(), t.getIncarnation(),
                t.getCatalogRevision(), t.getSchema(), t.getTable(), id, t.getPhysicalId(), t.getDatasetUri());
        return new Found<>(new Located(target, MetaWireCodec.decodeInstant(base.getCut().getObservedAt()),
                base.getCut().getApplied().getIndex()));
    }

    /** A valid empty Lance table returns zero. A missing table never does. */
    public ReadResult<Long> currentBase(Destination destination, Instant deadline, MetaCallDeadline workflow) {
        var target = destination.message();
        var request = ReadFileRegistryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setStageWork(StageImportWork.newBuilder().setTarget(target)).build();
        var response = authority.read(request, deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        if (!response.hasStageBase()) throw invalid("Missing Stage destination head");
        var base = response.getStageBase();
        authority.requireCut(base.getCut(), deadline);
        if (!target.equals(base.getTarget()) || !base.hasCurrentVersion() || base.getCurrentVersion() < 0) {
            throw invalid("Stage base differs from selected destination");
        }
        return new Found<>(base.getCurrentVersion());
    }

    public record Page(List<UUID> ids, long next) {
        public Page { ids = List.copyOf(ids); }
    }

    /** Bounded queue selection. It confers no permission to inspect a source or perform a HEAD. */
    public ReadResult<Page> runnable(boolean exact, boolean includeFrozenWrites, long after, int limit,
            Instant deadline, MetaCallDeadline workflow) {
        if (includeFrozenWrites && !exact) throw new IllegalArgumentException("Frozen imports require exact mode");
        if (limit < 1 || limit > 8 || after < 0) throw invalid("Invalid Stage queue range");
        var poll = StageImportPoll.newBuilder().setExact(exact).setAfter(after).setLimit(limit)
                .setIncludeFrozenWrites(includeFrozenWrites);
        return page(StageImportWork.newBuilder().setPoll(poll).build(), limit, after, deadline, workflow);
    }

    public ReadResult<Page> expired(int limit, Instant deadline, MetaCallDeadline workflow) {
        if (limit < 1 || limit > 16) throw invalid("Invalid Stage expiration limit");
        return page(StageImportWork.newBuilder().setExpiredLimit(limit).build(), limit, 0, deadline, workflow);
    }

    private ReadResult<Page> page(StageImportWork work, int limit, long after, Instant deadline,
            MetaCallDeadline workflow) {
        var request = ReadFileRegistryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setStageWork(work).build();
        var response = authority.read(request, deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        if (!response.hasStageQueue()) throw invalid("Missing Stage queue page");
        var page = response.getStageQueue();
        authority.requireCut(page.getCut(), deadline);
        long next = page.getNext();
        if (page.getImportIdCount() > limit || next != 0 && (next <= after
                || next > page.getCut().getApplied().getIndex())) {
            throw invalid("Invalid Stage queue cursor");
        }
        var ids = new LinkedHashSet<UUID>();
        for (var raw : page.getImportIdList()) {
            if (raw.size() != 16) throw invalid("Malformed Stage queue entry");
            var buffer = raw.asReadOnlyByteBuffer();
            var id = new UUID(buffer.getLong(), buffer.getLong());
            if (id.equals(new UUID(0, 0)) || !ids.add(id)) throw invalid("Invalid Stage queue identity");
        }
        return new Found<>(new Page(List.copyOf(ids), next));
    }
}
