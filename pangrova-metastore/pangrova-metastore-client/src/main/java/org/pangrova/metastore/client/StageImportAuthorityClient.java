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
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/** Request journal on the FILE route. Provider work requires separate execution ownership. */
@Internal
public final class StageImportAuthorityClient {
    public static final int MAX_SUBMISSION = 48 * 1024;
    private static final int MAX_HEAD_BYTES = 4096;
    private static final int MAX_ORIGINAL = 8192;
    private static final int RESERVE = 6;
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

    /** Cancellation compares this row revision, never the unrelated current read cut. */
    public record Stored(ByteString original, long revision, boolean cancelRequested,
            List<Head> discovered, Head rejected, Instant sealedAt, boolean aborted) {
        public Stored {
            if (revision <= 0) throw invalid("Missing Stage import revision");
            original = checked(original);
            discovered = List.copyOf(discovered);
            if (discovered.size() > MAX_SOURCES || discovered.stream().anyMatch(head -> head.version() == null)
                    || rejected != null && (!aborted || cancelRequested)
                    || aborted && (sealedAt != null || !cancelRequested && rejected == null)) {
                throw invalid("Inconsistent Stage job");
            }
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
        owner.requireCurrent(actor);
        if ((step == Step.OBSERVE || step == Step.REJECT) != (observation != null)) {
            throw invalid("Missing or unexpected Stage HEAD");
        }
        byte[] change = encode(out -> {
            out.writeLong(owner.fence());
            out.writeByte(step.tag);
            if (observation != null) {
                out.writeShort(current.discovered().size());
                observation.write(out);
            }
        });
        return commit(actor, current.original(), current.revision(), ByteString.copyFrom(change), deadline, workflow);
    }

    /** The original is a private preparation seal, never a SQL task or an HTTP bearer. */
    public MutationOutcome<Long> reserve(SourceCoordinatorActor actor, Owner owner, Stored current,
            ByteString preparation, Instant deadline, MetaCallDeadline workflow) {
        owner.requireCurrent(actor);
        if (current.sealedAt() == null || preparation.isEmpty() || preparation.size() > MAX_ORIGINAL) {
            throw invalid("Invalid Stage preparation");
        }
        byte[] change = encode(out -> {
            out.writeLong(owner.fence());
            out.writeByte(RESERVE);
            frame(out, preparation.toByteArray());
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
        var encoded = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_STAGE_IMPORT_VALUE,
                SourceFileRegistryIntentCodec.newOperationId(), body, deadline);
        var request = SourceAuthorityChecks.original(route, encoded.operationId(), encoded.intentSha256(), deadline)
                .setStageImport(encoded.envelope()).build();
        return authority.mutate(request, workflow, receipt -> {
            if (!receipt.getStageImportSha256().equals(ByteString.copyFrom(hash(DOMAIN, body)))
                    || receipt.getAppliedRevision() <= expected) {
                throw invalid("Stage import receipt differs from the original change");
            }
            return new Applied<>(receipt.getAppliedRevision(), true);
        });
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
        return read(ownedRequest(id, actor, owner, null, deadline), deadline, workflow);
    }

    private ReadFileRegistryRequest ownedRequest(UUID id, SourceCoordinatorActor actor, Owner owner,
            String taskId, Instant deadline) {
        owner.requireCurrent(actor);
        var bytes = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
        var selection = StageImportOwned.newBuilder().setImportId(ByteString.copyFrom(bytes.array()))
                .setOwnerId(owner.coordinator()).setOwnerIncarnation(owner.incarnation()).setFence(owner.fence());
        if (taskId != null) selection.setPreparationTaskId(taskId);
        return ReadFileRegistryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setStageWork(StageImportWork.newBuilder().setOwned(selection)).build();
    }

    /** Only an exact original authorizes drain. A missing response never implies closure. */
    public ReadResult<ByteString> preparation(UUID id, SourceCoordinatorActor actor, Owner owner,
            Stored current, String taskId, Instant deadline, MetaCallDeadline workflow) {
        var request = ownedRequest(id, actor, owner, Objects.requireNonNull(taskId), deadline);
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
        return new Found<>(MetaWireCodec.snapshot(value.getOriginalPreparation()));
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
        if (!value.hasCancelRequested() || !value.getOriginalPreparation().isEmpty()
                || value.getRevision() > value.getCut().getApplied().getIndex()) {
            throw invalid("Incomplete Stage import observation");
        }
        return new Found<>(new Stored(value.getCanonicalSubmission(), value.getRevision(), value.getCancelRequested(),
                value.getDiscoveredList().stream().map(Head::from).toList(),
                value.hasRejected() ? Head.from(value.getRejected()) : null,
                value.hasSealedAt() ? MetaWireCodec.decodeInstant(value.getSealedAt()) : null, value.getAborted()));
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
    public ReadResult<Page> runnable(boolean exact, long after, int limit, Instant deadline,
            MetaCallDeadline workflow) {
        if (limit < 1 || limit > 8 || after < 0) throw invalid("Invalid Stage queue range");
        var poll = StageImportPoll.newBuilder().setExact(exact).setAfter(after).setLimit(limit);
        var request = ReadFileRegistryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setStageWork(StageImportWork.newBuilder().setPoll(poll)).build();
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
