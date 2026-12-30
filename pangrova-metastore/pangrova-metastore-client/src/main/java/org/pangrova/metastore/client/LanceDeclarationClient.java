package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.meta.v1.LanceClosedDataFile;
import org.pangrova.protocol.meta.v1.LanceDeclarationObservation;
import org.pangrova.metastore.client.StageImportAuthorityClient.Destination;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadLanceBlobAcceptanceRequest;
import org.pangrova.protocol.meta.v1.ReadLanceBlobAcceptanceResponse;
import org.pangrova.protocol.meta.v1.ReadLanceDeclarationRequest;
import org.pangrova.protocol.meta.v1.ReadLanceDeclarationResponse;
import org.pangrova.protocol.meta.v1.ReadLanceMaintenanceSourceRequest;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Read the original format bytes only under the current INSERT authority for one physical table. */
@Internal
public final class LanceDeclarationClient {
    private static final int MAX_FRAME = 96 * 1024;
    private static final int MAX_MAINTENANCE_FRAME = 4 * 1024 * 1024;
    private static final int MAX_MEMBERS = 256;
    private static final long MAX_DATA_BYTES = 64L * 1024 * 1024;
    private static final int MAX_DOCUMENT = 48 * 1024;
    private static final String ERROR = "Invalid Lance declaration";
    private static final int MAX_NAME = 3 * 255;
    private static final int MAX_PRINCIPAL = 3 * 512;
    private static final int MAX_EXECUTION = 128;
    private static final byte[] STATEMENT = ascii("PANGROVA-META-ORIGINAL-LANCE-CREATE-DDL-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-ORIGINAL-LANCE-CREATE-OP-V17\0");
    private static final byte[] PHYSICAL = ascii("PANGROVA-META-LANCE-PHYSICAL-ID-V17\0");
    private static final long VERSION_MASK = 0xf000L;
    private static final long VERSION_EIGHT = 0x8000L;
    private static final long VARIANT_PAYLOAD = 0x3fff_ffff_ffff_ffffL;
    private final Channel channel;
    private final ReadRoute route;

    LanceDeclarationClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    /** Select the same fresh physical root on every reconstruction of this exact DDL. */
    public static String physicalId(String execution, String acceptanceSha256) {
        var id = ByteBuffer.wrap(hash(PHYSICAL, encode(out -> {
            text(out, execution, MAX_EXECUTION);
            out.write(digestBytes(acceptanceSha256));
        })));
        return new UUID(id.getLong() & ~VERSION_MASK | VERSION_EIGHT,
                id.getLong() & VARIANT_PAYLOAD | Long.MIN_VALUE).toString();
    }

    /** Exact declaration produced by the format and fingerprinted by the native schema owner. */
    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, String actor,
                         long authorizationRevision, long namespaceGeneration,
                         SourcePublicationIntentCodec.SourceIdentity source,
                         ByteString schema, ByteString document) {
        public Intent {
            if (namespaceGeneration < 0 || document.isEmpty() || document.size() > MAX_DOCUMENT || authorizationRevision <= 0
                    || !source.tableId().equals(physicalId(owner.anchor().executionId(), acceptanceSha256))
                    || source.generation() != 1 || !source.datasetUri().endsWith("/" + source.tableId() + ".lance")) {
                throw invalid(ERROR);
            }
            SourceAuthorityChecks.copyDigest(schema.toByteArray(), "Lance physical schema");
        }

        private byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptanceSha256));
                text(out, source.tenant(), MAX_NAME);
                text(out, actor, MAX_PRINCIPAL);
                out.writeLong(authorizationRevision);
                out.writeLong(namespaceGeneration);
                SourcePublicationIntentCodec.writeSourceIdentity(out, source);
                out.write(schema.toByteArray());
                out.write(Sha256Digests.sha256().digest(document.toByteArray()));
                SourceCatalogIntentCodec.frame(out, document.toByteArray());
            });
        }

        public String statementSha256() {
            return HexFormat.of().formatHex(hash(STATEMENT, body()));
        }

        SourceAuthorityMutationRequest request(ReadRoute route, Instant deadline) {
            var operation = ByteString.copyFrom(hash(OPERATION, encode(out -> text(out, owner.anchor().executionId(),
                    MAX_EXECUTION))));
            var command = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_LANCE_DECLARATION_VALUE, operation, body(), deadline);
            return SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                    .setLanceDeclaration(command.envelope()).build();
        }
    }

    /** Resolve a lost response with the original command, never a second CREATE. */
    public long create(Intent intent, Instant deadline, MetaCallDeadline workflow) {
        var request = intent.request(route, deadline);
        var receipt = SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME);
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!request.getOperationId().equals(receipt.getLanceDeclarationSha256())) throw invalid(ERROR);
        return receipt.getAppliedRevision();
    }

    public record Name(String tenant, String principal, long authorizationRevision, String catalog,
                       String catalogIncarnation, long catalogRevision, String schema, String table) {}

    /** The original declaration and the current head are observed in the same read view. */
    public record Observed(long generation, long revision, long version, long rows, ByteString schema,
                           ByteString document, UUID uuid, String physicalId, String uri, String storageScope,
                           String payloadSha256, Optional<Parent> parent) {}

    public record Parent(String fingerprint, ExactReceipt manifest) {}

    private static Optional<Parent> parent(LanceDeclarationObservation row, String scope) {
        if (row.getVersion() == 0) {
            if (row.hasManifest() || !row.getCommitFingerprint().isEmpty()
                    || !row.getDeclarationSha256().equals(row.getHeadPayloadSha256())) throw invalid(ERROR);
            return Optional.empty();
        }
        if (!row.hasManifest()) throw invalid(ERROR);
        var closed = row.getManifest();
        var fingerprint = HexFormat.of().formatHex(SourceAuthorityChecks.copyDigest(
                row.getCommitFingerprint().toByteArray(), "Lance original publication"));
        return Optional.of(new Parent(fingerprint, manifest(row.getDatasetUri(), fingerprint, scope, closed)));
    }

    private static ExactReceipt manifest(String dataset, String fingerprint, String scope, LanceClosedDataFile closed) {
        // This is the canonical NativeAcceptedRoot path, never a lookup of the current provider object.
        var uri = dataset + "/_pangrova/prepared/" + fingerprint + ".manifest";
        var digest = SourceAuthorityChecks.copyDigest(closed.getSha256().toByteArray(), "Lance manifest");
        try {
            var revision = new ExactObjectRevision(StorageObjectScope.requireRemoteProvider(uri), scope,
                    closed.getObjectKey(), closed.getVersionId(), closed.getSizeBytes());
            if (!revision.matchesLocation(uri, closed.getSizeBytes())) throw invalid(ERROR);
            return new ExactReceipt(uri, revision, HexFormat.of().formatHex(digest));
        } catch (IllegalArgumentException invalidObject) {
            throw invalid(ERROR);
        }
    }

    /** A Stage permit already identifies the exact table. Never resolve a replacement under its old name. */
    public Observed read(SourceCoordinatorActor actor, Destination target, Instant deadline,
            MetaCallDeadline workflow) {
        var name = new Name(target.tenant(), target.principal(), target.authorizationRevision(), target.catalog(),
                target.catalogIncarnation(), target.catalogRevision(), target.schema(), target.table());
        var uuid = ByteBuffer.allocate(16).putLong(target.tableId().getMostSignificantBits())
                .putLong(target.tableId().getLeastSignificantBits());
        var request = request(actor, name, deadline).setTableUuid(ByteString.copyFrom(uuid.array()))
                .setPhysicalId(target.physicalId()).setDatasetUri(target.datasetUri()).build();
        return read(request, deadline, workflow);
    }

    /** Resolve the originally authorized name before opening a statement-local metadata lease. */
    public Observed read(SourceCoordinatorActor actor, Name name, Instant deadline, MetaCallDeadline workflow) {
        return read(request(actor, name, deadline).build(), deadline, workflow);
    }

    ReadLanceDeclarationRequest.Builder request(SourceCoordinatorActor actor, Name target, Instant deadline) {
        return ReadLanceDeclarationRequest.newBuilder().setRoute(route).setCoordinatorId(actor.coordinatorId())
                .setIncarnation(actor.coordinatorIncarnation()).setTenant(target.tenant()).setPrincipal(target.principal())
                .setAuthorizationRevision(target.authorizationRevision()).setCatalog(target.catalog())
                .setCatalogIncarnation(target.catalogIncarnation()).setCatalogRevision(target.catalogRevision())
                .setSchema(target.schema()).setTable(target.table())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
    }

    public record BlobAcceptance(String queryId, String commitFingerprint, long version, long rows, int fieldId,
                                 String uri, String storageScope, String manifestSha256, boolean currentHead,
                                 ExactReceipt manifest, Optional<RetentionOrigin> retention, Optional<RetentionHead> head) {}

    /** Original declaration plus the real accepted head coordinates, never the ordinary-write payload digest. */
    public record RetentionHead(UUID tableUuid, String physicalId, long generation, long revision,
            ByteString schema, ByteString declaration) {}

    public BlobAcceptance currentBlobForRetention(SourceCoordinatorActor actor, Name name, Instant deadline,
            MetaCallDeadline workflow) {
        return blob(actor, name, 0, Optional.empty(), Optional.empty(), true, deadline, workflow);
    }

    /** Exact Raft acceptance time and Native pack pointer. This metadata cannot authorize provider I/O. */
    public record RetentionOrigin(Instant acceptedAt, long acceptedRevision, Optional<String> parentFingerprint,
            ExactReceipt pack, Optional<String> parentPackSha256, String indexSha256, long indexBytes) {}

    /** Resolve a single accepted original in its current catalog generation, without disclosing other publications. */
    public BlobAcceptance acceptedBlob(SourceCoordinatorActor actor, Name name, long version,
            Optional<String> execution, Optional<String> fingerprint, Instant deadline, MetaCallDeadline workflow) {
        if (version <= 0 || execution.isPresent() == fingerprint.isPresent()) throw invalid(ERROR);
        return blob(actor, name, version, execution, fingerprint, false, deadline, workflow);
    }

    /** Resolve one accepted table version under its original writer and current catalog ACL. */
    public BlobAcceptance retainedBlob(SourceCoordinatorActor actor, Name name, long version,
            Instant deadline, MetaCallDeadline workflow) {
        if (version <= 0) throw invalid(ERROR);
        return blob(actor, name, version, Optional.empty(), Optional.empty(), true, deadline, workflow);
    }

    private BlobAcceptance blob(SourceCoordinatorActor actor, Name name, long version,
            Optional<String> execution, Optional<String> fingerprint, boolean retained,
            Instant deadline, MetaCallDeadline workflow) {
        var selected = request(actor, name, deadline).build();
        var call = ReadLanceBlobAcceptanceRequest.newBuilder().setSelection(selected).setVersion(version);
        boolean current = retained && version == 0;
        if (current) call.setAcceptedCurrent(true);
        else if (retained) call.setAcceptedVersion(true);
        execution.ifPresent(call::setExecutionId);
        fingerprint.ifPresent(value -> call.setFingerprint(ByteString.copyFrom(digestBytes(value))));
        var original = call.build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceBlobAcceptanceMethod(),
                ReadLanceBlobAcceptanceResponse.parser(), MAX_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, original, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            throw new IllegalStateException("Lance accepted Blob refused "
                    + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var row = response.getObservation();
        if (!response.hasObservation() || !row.getOriginal().equals(original)
                || row.getRows() <= 0 || !row.hasBlobFieldId() || row.getBlobFieldId() < 0
                || row.getDatasetUri().isBlank() || row.getExecutionId().isBlank()
                || execution.isPresent() && !row.getExecutionId().equals(original.getExecutionId())
                || fingerprint.isPresent() && !row.getFingerprint().equals(original.getFingerprint())) {
            throw invalid(ERROR);
        }
        var observed = ReadObservationChecks.requireReadCut(route, selected.getRoute(),
                row.getApplied(), row.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed, row.getObservationExpiresAt(), deadline, ERROR));
        var hex = HexFormat.of();
        var originalFingerprint = hex.formatHex(SourceAuthorityChecks.copyDigest(
                row.getFingerprint().toByteArray(), "Lance original fingerprint"));
        var scope = hex.formatHex(SourceAuthorityChecks.copyDigest(row.getStorageScopeSha256().toByteArray(),
                "Lance original storage"));
        if (!row.hasManifest() || row.getManifest().getSizeBytes() <= 0
                || row.getManifest().getSizeBytes() > 256L * 1024 * 1024
                || !row.getManifest().getSha256().equals(row.getManifestSha256())) throw invalid(ERROR);
        var closed = manifest(row.getDatasetUri(), originalFingerprint, scope, row.getManifest());
        if (row.hasRetentionOrigin() != retained || row.hasRetentionHead() != current) throw invalid(ERROR);
        Optional<RetentionHead> head = Optional.empty();
        if (current) {
            var meta = row.getRetentionHead();
            version = meta.getVersion();
            if (!row.getCurrentHead() || version <= 0 || version == Long.MAX_VALUE || !row.getDatasetUri().startsWith("s3://")
                    || meta.getHeadRevision() != version + 1 || meta.getGeneration() <= 0
                    || meta.getPhysicalId().isBlank() || meta.getTableUuid().size() != 16
                    || !row.getDatasetUri().endsWith("/" + meta.getPhysicalId() + ".lance")
                    || meta.getSchemaSha256().size() != 32 || meta.getDeclaration().isEmpty()
                    || meta.getDeclaration().size() > MAX_DOCUMENT || !meta.getDeclarationSha256().equals(
                            ByteString.copyFrom(Sha256Digests.sha256().digest(meta.getDeclaration().toByteArray())))) {
                throw invalid(ERROR);
            }
            var bytes = meta.getTableUuid().asReadOnlyByteBuffer();
            var uuid = new UUID(bytes.getLong(), bytes.getLong());
            if (uuid.version() != 8 || uuid.variant() != 2) throw invalid(ERROR);
            head = Optional.of(new RetentionHead(uuid, meta.getPhysicalId(), meta.getGeneration(),
                    meta.getHeadRevision(), meta.getSchemaSha256(), meta.getDeclaration()));
        }
        var origin = retained ? Optional.of(retention(row.getRetentionOrigin(), version, originalFingerprint,
                row.getDatasetUri(), scope, observed, row.getApplied().getIndex())) : Optional.<RetentionOrigin>empty();
        workflow.requireLive();
        return new BlobAcceptance(row.getExecutionId(), originalFingerprint, version, row.getRows(),
                row.getBlobFieldId(), row.getDatasetUri(), scope, closed.sha256(), row.getCurrentHead(), closed, origin, head);
    }

    private static RetentionOrigin retention(org.pangrova.protocol.meta.v1.LanceBlobRetentionOrigin proof,
            long version, String fingerprint, String dataset, String scope, Instant observed, long applied) {
        if (!proof.hasAcceptedAt() || proof.getAcceptedRevision() <= 0
                || Long.compareUnsigned(proof.getAcceptedRevision(), applied) > 0 || !proof.hasExtentPack()) {
            throw invalid(ERROR);
        }
        var accepted = MetaWireCodec.decodeInstant(proof.getAcceptedAt());
        var pack = proof.getExtentPack();
        long indexBytes = proof.getPackIndexBytes();
        if (accepted.isAfter(observed) || indexBytes <= 0 || indexBytes > 64 * 1024
                || pack.getSizeBytes() <= indexBytes || pack.getSizeBytes() > 1024 * 1024
                || (version == 1) != proof.getParentFingerprint().isEmpty()
                || proof.getParentFingerprint().isEmpty() != proof.getParentPackSha256().isEmpty()) throw invalid(ERROR);
        var hex = HexFormat.of();
        var packSha = hex.formatHex(SourceAuthorityChecks.copyDigest(pack.getSha256().toByteArray(), "Blob extent pack"));
        var indexSha = hex.formatHex(SourceAuthorityChecks.copyDigest(proof.getPackIndexSha256().toByteArray(), "Blob extent index"));
        var parent = optionalSha(proof.getParentFingerprint());
        var parentPack = optionalSha(proof.getParentPackSha256());
        if (parent.filter(fingerprint::equals).isPresent() || parentPack.filter(packSha::equals).isPresent()) throw invalid(ERROR);
        String uri = dataset + "/_pangrova/blob-extents/" + fingerprint + "/" + packSha + ".bin";
        var revision = new ExactObjectRevision(StorageObjectScope.requireRemoteProvider(uri), scope,
                pack.getObjectKey(), pack.getVersionId(), pack.getSizeBytes());
        if (!revision.matchesLocation(uri, pack.getSizeBytes())) throw invalid(ERROR);
        return new RetentionOrigin(accepted, proof.getAcceptedRevision(), parent,
                new ExactReceipt(uri, revision, packSha), parentPack, indexSha, indexBytes);
    }

    private static Optional<String> optionalSha(ByteString bytes) {
        return bytes.isEmpty() ? Optional.empty() : Optional.of(HexFormat.of().formatHex(
                SourceAuthorityChecks.copyDigest(bytes.toByteArray(), "original Blob ancestry")));
    }

    /** Only the admitted table, task owner, current ACL and original run may borrow physical members. */
    public record Maintenance(Name name, UUID table, String physicalId, String datasetUri,
                              UUID run, long epoch, long fence,
                              String catalogSha256, String tableSha256, String securitySha256) {
        public Maintenance {
            if (epoch <= 0 || fence <= 0 || physicalId.isBlank() || datasetUri.isBlank()) throw invalid(ERROR);
        }
    }

    public record Source(Observed head, List<ExactReceipt> data) {
        public Source {
            data = List.copyOf(data);
            if (head.parent().isEmpty() || head.version() <= 0 || head.rows() < 0
                    || data.isEmpty() && head.rows() != 0 || data.size() > MAX_MEMBERS) throw invalid(ERROR);
        }
    }

    private static ByteString id(UUID value) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array());
    }

    public Source maintenance(SourceCoordinatorActor actor, Maintenance original, Instant deadline,
            MetaCallDeadline workflow) {
        var selected = request(actor, original.name(), deadline).setTableUuid(id(original.table()))
                .setPhysicalId(original.physicalId()).setDatasetUri(original.datasetUri()).build();
        var call = ReadLanceMaintenanceSourceRequest.newBuilder().setSelection(selected)
                .setRunUuid(id(original.run())).setTableEpoch(original.epoch()).setExecutionFence(original.fence())
                .setCatalogSha256(ByteString.copyFrom(digestBytes(original.catalogSha256())))
                .setTableSha256(ByteString.copyFrom(digestBytes(original.tableSha256())))
                .setSecuritySha256(ByteString.copyFrom(digestBytes(original.securitySha256()))).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceMaintenanceSourceMethod(),
                ReadLanceDeclarationResponse.parser(), MAX_MAINTENANCE_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, call, MAX_MAINTENANCE_FRAME, workflow);
        var head = decode(response, selected, deadline, workflow);
        var row = response.getObservation();
        if (!row.hasMaintenance() || !call.equals(row.getMaintenance()) || row.getDataFilesCount() == 0
                || row.getDataFilesCount() > MAX_MEMBERS) throw invalid(ERROR);
        var members = members(head, row);
        workflow.requireLive();
        return new Source(head, members);
    }

    /** Same principal, same authorization cut and original writer for every member of a sealed append chain. */
    public Source originalMembers(SourceCoordinatorActor actor, Name name, Observed expected, Instant deadline,
            MetaCallDeadline workflow) {
        var fingerprint = expected.parent().orElseThrow().fingerprint();
        var selected = request(actor, name, deadline).setTableUuid(id(expected.uuid()))
                .setPhysicalId(expected.physicalId()).setDatasetUri(expected.uri())
                .setOriginalVersion(expected.version()).setOriginalFingerprint(ByteString.copyFrom(digestBytes(fingerprint)))
                .build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(), MAX_MAINTENANCE_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, selected, MAX_MAINTENANCE_FRAME, workflow);
        var head = decode(response, selected, deadline, workflow);
        var row = response.getObservation();
        // Empty is meaningful only in response to this exact (version,fingerprint) selector,
        // after the server checked the elected zero-row sidecars, original publication and SQL journal.
        if (!head.equals(expected) || row.hasMaintenance()
                || row.getDataFilesCount() == 0 && head.rows() != 0
                || row.getDataFilesCount() > MAX_MEMBERS) throw invalid(ERROR);
        var result = new Source(head, members(head, row));
        workflow.requireLive();
        return result;
    }

    /** Resolves only the admitted Dataset's historical metadata; an empty data list here is not a physical observation. */
    public Observed datasetDeclaration(SourceCoordinatorActor actor, Name name, Observed current,
            TrainingDatasetClient.Observed dataset, Instant deadline, MetaCallDeadline workflow) {
        var request = held(actor, name, current, dataset, false, deadline);
        var original = read(request, deadline, workflow);
        requireDatasetOrigin(original, current, request);
        return original;
    }

    /** Only a live held publication may expose the true original object roster, including a proved zero-row roster. */
    public Source datasetMembers(SourceCoordinatorActor actor, Name name, Observed current,
            TrainingDatasetClient.Observed dataset, Instant deadline, MetaCallDeadline workflow) {
        var request = held(actor, name, current, dataset, true, deadline);
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(), MAX_MAINTENANCE_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, request, MAX_MAINTENANCE_FRAME, workflow);
        var original = decode(response, request, deadline, workflow);
        requireDatasetOrigin(original, current, request);
        var row = response.getObservation();
        if (row.hasMaintenance() || row.getDataFilesCount() > MAX_MEMBERS
                || row.getDataFilesCount() == 0 && original.rows() != 0) throw invalid(ERROR);
        var source = new Source(original, members(original, row));
        workflow.requireLive();
        return source;
    }

    private ReadLanceDeclarationRequest held(SourceCoordinatorActor actor, Name name, Observed current,
            TrainingDatasetClient.Observed dataset, boolean members, Instant deadline) {
        var row = dataset.row();
        var key = row.key();
        if (dataset.revision() <= 0 || dataset.retired() || !name.tenant().equals(key.tenant())
                || !name.principal().equals(row.principal()) || name.authorizationRevision() != dataset.authorizationRevision()
                || members && !dataset.physicalReadAuthorized()) throw invalid(ERROR);
        String fqn = name.catalog() + "." + name.schema() + "." + name.table();
        var original = row.holds().stream().filter(h -> h.source().equals(fqn)).findFirst().orElseThrow();
        var selected = original.lance().orElseThrow();
        if (original.phase() == TrainingDatasetClient.Phase.ABSENT
                || members && original.phase() != TrainingDatasetClient.Phase.PINNED
                || !selected.physicalId().equals(current.physicalId()) || selected.snapshot() > current.version()
                || !current.schema().equals(selected.schema())) throw invalid(ERROR);
        var claim = org.pangrova.protocol.meta.v1.LanceDatasetOriginal.newBuilder()
                .setDatasetCatalog(key.catalog()).setDatasetSchema(key.schema()).setDatasetName(key.dataset())
                .setDatasetVersion(key.version()).setOwner(selected.owner()).setHoldSha256(original.identity())
                .setSourceVersion(selected.snapshot()).setMembershipSha256(selected.membership())
                .setManifestSha256(selected.manifest()).setIncludeMembers(members);
        return request(actor, name, deadline).setTableUuid(id(current.uuid())).setPhysicalId(current.physicalId())
                .setDatasetUri(current.uri()).setDatasetOriginal(claim).build();
    }

    private static void requireDatasetOrigin(Observed historical, Observed current, ReadLanceDeclarationRequest request) {
        var held = request.getDatasetOriginal();
        var parent = historical.parent().orElseThrow();
        if (!historical.uuid().equals(current.uuid()) || historical.generation() != current.generation()
                || !historical.schema().equals(current.schema()) || !historical.document().equals(current.document())
                || !historical.storageScope().equals(current.storageScope())
                || historical.version() != held.getSourceVersion()
                || !parent.fingerprint().equals(HexFormat.of().formatHex(held.getMembershipSha256().toByteArray()))
                || !parent.manifest().sha256().equals(HexFormat.of().formatHex(held.getManifestSha256().toByteArray())))
            throw invalid(ERROR);
    }

    private static List<ExactReceipt> members(Observed head, LanceDeclarationObservation row) {
        var base = java.net.URI.create(head.uri());
        var prefix = base.getRawPath().substring(1) + "/data/";
        var provider = StorageObjectScope.remoteProvider(head.uri()).orElseThrow();
        var items = new java.util.TreeMap<String, ExactReceipt>();
        for (var file : row.getDataFilesList()) {
            var key = file.getObjectKey();
            if (!key.startsWith(prefix) || !key.substring(prefix.length()).matches("attempt-[a-f0-9]{64}(-[0-9]{3})?\\.lance")
                    || file.getSizeBytes() <= 0 || file.getSizeBytes() > MAX_DATA_BYTES) throw invalid(ERROR);
            var uri = head.uri() + "/data/" + key.substring(prefix.length());
            var version = new ExactObjectRevision(provider, head.storageScope(), key, file.getVersionId(),
                    file.getSizeBytes());
            var digest = SourceAuthorityChecks.copyDigest(file.getSha256().toByteArray(), "Lance data member");
            if (!version.matchesLocation(uri, file.getSizeBytes())
                    || items.putIfAbsent(uri, new ExactReceipt(uri, version, HexFormat.of().formatHex(digest)))
                    != null) throw invalid(ERROR);
        }
        return List.copyOf(items.values());
    }

    private Observed read(ReadLanceDeclarationRequest request, Instant deadline, MetaCallDeadline workflow) {
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(), MAX_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, request, MAX_FRAME, workflow);
        var row = response.getObservation();
        if (row.hasMaintenance() || row.getDataFilesCount() != 0) throw invalid(ERROR);
        return decode(response, request, deadline, workflow);
    }

    private Observed decode(ReadLanceDeclarationResponse response, ReadLanceDeclarationRequest request,
            Instant deadline, MetaCallDeadline workflow) {
        if (response.hasUnavailable()) {
            throw new IllegalStateException("Lance declaration refused "
                    + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var row = response.getObservation();
        if (!response.hasObservation() || !row.getSelection().equals(request)
                || row.getDeclaration().isEmpty() || row.getDeclaration().size() > MAX_DOCUMENT
                || !row.getDeclarationSha256().equals(ByteString.copyFrom(
                        Sha256Digests.sha256().digest(row.getDeclaration().toByteArray())))
                || row.getGeneration() <= 0 || row.getHeadRevision() <= 0 || row.getVersion() < 0
                || row.getRowCount() < 0 || row.getVersion() == 0 && row.getRowCount() != 0) throw invalid(ERROR);
        SourceAuthorityChecks.copyDigest(row.getSchemaSha256().toByteArray(), "Lance schema");
        var observed = ReadObservationChecks.requireReadCut(route, row.getSelection().getRoute(),
                row.getApplied(), row.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed, row.getObservationExpiresAt(), deadline, ERROR));
        var id = row.getTableUuid();
        if (id.size() != 16 || row.getPhysicalId().isBlank() || row.getDatasetUri().isBlank()
                || !row.getDatasetUri().endsWith("/" + row.getPhysicalId() + ".lance")
                || !request.getTableUuid().isEmpty() && (!request.getTableUuid().equals(id)
                    || !request.getPhysicalId().equals(row.getPhysicalId())
                    || !request.getDatasetUri().equals(row.getDatasetUri()))) throw invalid(ERROR);
        var uuid = id.asReadOnlyByteBuffer();
        var storage = SourceAuthorityChecks.copyDigest(row.getExactStorageScopeSha256().toByteArray(), "Lance storage");
        var scope = HexFormat.of().formatHex(storage);
        var payload = SourceAuthorityChecks.copyDigest(row.getHeadPayloadSha256().toByteArray(), "Lance head payload");
        if (row.getGeneration() != 1 || row.getHeadRevision() - 1 != row.getVersion()) throw invalid(ERROR);
        return new Observed(row.getGeneration(), row.getHeadRevision(), row.getVersion(), row.getRowCount(),
                row.getSchemaSha256(), row.getDeclaration(), new UUID(uuid.getLong(), uuid.getLong()),
                row.getPhysicalId(), row.getDatasetUri(), scope, HexFormat.of().formatHex(payload), parent(row, scope));
    }
}
