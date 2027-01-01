package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Table;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMember;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.IcebergInputObservation;
import org.pangrova.protocol.meta.v1.IcebergInputSnapshot;
import org.pangrova.protocol.meta.v1.IcebergMetadataSelection;
import org.pangrova.protocol.meta.v1.IcebergQualitySelection;
import org.pangrova.protocol.meta.v1.ReadIcebergInputRequest;
import org.pangrova.protocol.meta.v1.ReadIcebergInputResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;

/** One cut for table identity, native metadata and access policy. Never an execution grant. */
@Internal
public final class IcebergInputReader {
    private static final int MAX_LOCATION_BYTES = 4096;
    private static final int MAX_COLUMNS = 1024;
    private static final int REQUEST_LIMIT = 16 * 1024;
    private static final int RESPONSE_LIMIT = 1024 * 1024;
    private final Channel channel;
    private final ReadRoute route;
    private final String certificate;

    IcebergInputReader(Channel channel, ReadRoute route, String certificate) {
        this.channel = channel;
        this.route = route;
        this.certificate = certificate;
    }

    public record Target(String tenant, String principal, long authorizationRevision, String catalog,
            String incarnation, long catalogRevision, String schema, String table) {
        public Target {
            for (var name : List.of(tenant, catalog, incarnation, schema, table)) {
                QualityRuleIntentCodec.identifier(name, 256);
            }
            QualityRuleIntentCodec.identifier(principal, 1024);
            if (principal.length() > 512) throw new IllegalArgumentException("Oversized SQL principal");
            if (authorizationRevision <= 0 || catalogRevision <= 0) {
                throw new IllegalArgumentException("Missing table read revisions");
            }
        }
    }

    /** A verified no-snapshot declaration or write parent has no positive snapshot on the wire. */
    public record PositiveParent(String membership,String fingerprint,long sequence,
            com.google.protobuf.ByteString canonicalEvidence,com.google.protobuf.ByteString sourceScope) {
        public PositiveParent {
            digestBytes(membership);digestBytes(fingerprint);
            if(sequence<1 || sequence==Long.MAX_VALUE || membership.equals("0".repeat(64)) || fingerprint.equals("0".repeat(64))
                    || canonicalEvidence.isEmpty() || canonicalEvidence.size()>32*1024 || sourceScope.isEmpty() || sourceScope.size()>org.pangrova.metastore.api.ImmutableRootRef.MAX_SCOPE_BYTES)throw invalid("invalid ordinary positive parent");
        }
    }
    public record Snapshot(long headRevision, long snapshotId, String headSha256, Optional<String> writePolicy,
            boolean ordinaryFirstWrite, Optional<String> emptyDeclarationProof, Optional<PositiveParent> positiveParent) {
        public Snapshot(long headRevision,long snapshotId,String headSha256,Optional<String> writePolicy,
                boolean ordinaryFirstWrite,Optional<String> emptyDeclarationProof) {
            this(headRevision,snapshotId,headSha256,writePolicy,ordinaryFirstWrite,emptyDeclarationProof,Optional.empty());
        }
        public boolean ordinaryWrite(){return ordinaryFirstWrite || positiveParent.isPresent();}
        public Snapshot(long headRevision, long snapshotId, String headSha256, Optional<String> writePolicy,
                boolean ordinaryFirstWrite) {
            this(headRevision,snapshotId,headSha256,writePolicy,ordinaryFirstWrite,Optional.empty());
        }
        public Snapshot(long headRevision, long snapshotId, String headSha256, Optional<String> writePolicy) {
            this(headRevision, snapshotId, headSha256, writePolicy, false);
        }
        public Snapshot(long headRevision, long snapshotId, String headSha256) {
            this(headRevision, snapshotId, headSha256, Optional.empty());
        }
        public Snapshot {
            digestBytes(headSha256);
            writePolicy.ifPresent(SourceCatalogIntentCodec::digestBytes);
            emptyDeclarationProof.ifPresent(SourceCatalogIntentCodec::digestBytes);
            if (positiveParent.isPresent() && (headRevision<=1 || snapshotId<=0 || ordinaryFirstWrite || emptyDeclarationProof.isPresent()
                    || writePolicy.isEmpty() || positiveParent.orElseThrow().sequence()+1!=headRevision)) throw invalid("mixed ordinary parent");
            if (headRevision <= 0 || snapshotId <= 0 && (snapshotId != -1
                            || writePolicy.isEmpty() && emptyDeclarationProof.isEmpty())
                    || emptyDeclarationProof.isPresent() && (snapshotId != -1 || headRevision != 1
                            || writePolicy.isPresent() || ordinaryFirstWrite)
                    || ordinaryFirstWrite && (headRevision != 1 || snapshotId != -1 || writePolicy.isEmpty())) {
                throw new IllegalArgumentException("Invalid snapshot");
            }
        }

        IcebergInputSnapshot wire() {
            var wire = IcebergInputSnapshot.newBuilder().setHeadRevision(headRevision)
                    .setHeadSha256(ByteString.copyFrom(digestBytes(headSha256)));
            if (snapshotId > 0) wire.setSnapshotId(snapshotId);
            return wire.build();
        }
    }

    public record Child(SourceCatalogIntentCodec.DdlOwner parent, String acceptanceSha256, String executionId,
            long token, long ruleId, long ruleRevision, Optional<String> writeCommitFingerprint) {
        public Child {
            writeCommitFingerprint.ifPresent(SourceCatalogIntentCodec::digestBytes);
            digestBytes(acceptanceSha256);
            AnchorIdentity.requireOrdinaryExecution(executionId);
            if (token <= parent.anchor().fencingToken() || parent.anchor().executionId().equals(executionId)
                    || ruleId <= 0 || ruleRevision < ruleId) {
                throw new IllegalArgumentException("Invalid quality read owner");
            }
        }

        IcebergQualitySelection wire() {
            var grant = parent.anchor();
            var wire = IcebergQualitySelection.newBuilder().setParentExecutionId(grant.executionId())
                    .setOwnerId(grant.ownerId()).setOwnerIncarnation(grant.ownerIncarnation())
                    .setFence(grant.fencingToken()).setCoordinatorEnrollmentRevision(parent.enrollmentRevision())
                    .setCoordinatorCertificateSha256(ByteString.copyFrom(digestBytes(parent.coordinatorCertificate())))
                    .setAcceptanceSha256(ByteString.copyFrom(digestBytes(acceptanceSha256)))
                    .setChildExecutionId(executionId).setChildToken(token).setRuleId(ruleId)
                    .setRuleRevision(ruleRevision);
            writeCommitFingerprint.ifPresent(fp ->
                    wire.setWriteCommitFingerprint(ByteString.copyFrom(digestBytes(fp))));
            return wire.build();
        }
    }

    public sealed interface Result permits Input, Unavailable {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason) implements Result {}

    public record Column(int id, String name, boolean readable, Optional<String> mask, Map<String, String> tags) {
        public Column {
            tags = Map.copyOf(tags);
        }

        public boolean requiresMask() {
            return mask.isPresent() || tags.containsKey("pii_type");
        }
    }

    /** Native membership, a signed SDK roster and metadata-only observations remain distinct. */
    public record Input(UUID uuid, Table table, Snapshot snapshot, ExactObjectRevision metadata, String metadataSha256,
            Optional<String> membershipSha256, Optional<String> signedRosterSha256, List<ReadMember> members,
            Optional<String> rowFilter, List<Column> columns, long tagRevision, Instant expiresAt,
            Optional<IcebergNativeMembershipEvidence> nativeEvidence)
            implements Result {
        public Input(UUID uuid,Table table,Snapshot snapshot,ExactObjectRevision metadata,String metadataSha256,
                Optional<String> membershipSha256,Optional<String> signedRosterSha256,List<ReadMember> members,
                Optional<String> rowFilter,List<Column> columns,long tagRevision,Instant expiresAt){
            this(uuid,table,snapshot,metadata,metadataSha256,membershipSha256,signedRosterSha256,members,rowFilter,columns,tagRevision,expiresAt,Optional.empty());
        }
        public Input {
            columns = List.copyOf(columns);
            members = List.copyOf(members);
            if (nativeEvidence.isPresent() && (membershipSha256.isEmpty() || signedRosterSha256.isPresent()
                    || !members.isEmpty() || rowFilter.isPresent() || columns.isEmpty()
                    || columns.stream().anyMatch(c -> !c.readable() || c.requiresMask()))) {
                throw new IllegalArgumentException("Native evidence requires a complete unfiltered, unmasked input");
            }
            if ((snapshot.writePolicy().isPresent() || snapshot.emptyDeclarationProof().isPresent())
                    && (signedRosterSha256.isPresent()
                    || membershipSha256.isPresent() || !members.isEmpty())) {
                throw new IllegalArgumentException("A write-only parent cannot also claim a scan roster");
            }
        }

        public Optional<String> writeProof() {
            return snapshot.writePolicy().or(() -> signedRosterSha256);
        }

        boolean unfilteredAt(Instant now) {
            return now.isBefore(expiresAt) && !columns.isEmpty() && rowFilter.isEmpty()
                    && columns.stream().allMatch(column -> column.readable() && !column.requiresMask());
        }

        /** Check the same signed physical parent before charging a CDC execution and at task issuance. */
        public boolean supportsCdcAppend(Instant now) {
            return snapshot.snapshotId() > 0 && snapshot.writePolicy().isEmpty()
                    && signedRosterSha256.isPresent() && !members.isEmpty()
                    && membershipSha256.isEmpty() && unfilteredAt(now);
        }
    }

    /** Read the current declaration or recheck the exact snapshot using the original deadline. */
    public Result read(Target target, Optional<UUID> uuid, Optional<Snapshot> snapshot, Optional<Child> child,
            Instant deadline, MetaCallDeadline workflow) {
        return read(target, uuid, snapshot, child, deadline, workflow, false);
    }

    public Result writeParent(Target target, Optional<UUID> uuid, Optional<Snapshot> snapshot,
            Instant deadline, MetaCallDeadline workflow) {
        return read(target, uuid, snapshot, Optional.empty(), deadline, workflow, true);
    }

    /** Exact published Dataset source held by this authenticated public snapshot read. No mutation policy is returned. */
    public Result readDatasetSnapshot(Target target, UUID uuid, Snapshot snapshot, TrainingDatasetClient.Key dataset,
            ByteString sourceIdentity, ByteString leaseIdentity, ByteString originalManifest, String execution,
            ByteString acceptance, List<String> columns, Instant deadline, MetaCallDeadline workflow) {
        if (!dataset.tenant().equals(target.tenant()) || uuid.equals(new UUID(0, 0)) || snapshot.snapshotId() <= 0
                || snapshot.headRevision() < 2 || snapshot.writePolicy().isPresent() || columns.isEmpty()
                || columns.size() > 256 || java.util.Set.copyOf(columns).size() != columns.size()) throw invalid("Missing original Dataset scope");
        for (var id : List.of(sourceIdentity, leaseIdentity, originalManifest, acceptance)) {
            SourceAuthorityChecks.requireNonzeroDigest(id.toByteArray(), "Original Dataset source");
        }
        AnchorIdentity.requireOrdinaryExecution(execution);
        var scope = org.pangrova.protocol.meta.v1.IcebergDatasetSnapshotSelection.newBuilder()
                .setDataset(org.pangrova.protocol.meta.v1.IcebergDatasetVersion.newBuilder().setTenant(dataset.tenant())
                        .setCatalog(dataset.catalog()).setSchema(dataset.schema()).setName(dataset.dataset()).setVersion(dataset.version()))
                .setSourceHoldSha256(sourceIdentity).setReadLeaseIdentitySha256(leaseIdentity).setDatasetManifestSha256(originalManifest)
                .setOriginalReadId(execution).setAcceptanceSha256(acceptance);
        var request = ReadIcebergInputRequest.newBuilder().setRoute(route).setTenant(target.tenant()).setPrincipal(target.principal())
                .setAuthorizationRevision(target.authorizationRevision()).setCatalog(target.catalog()).setCatalogIncarnation(target.incarnation())
                .setCatalogRevision(target.catalogRevision()).setSchema(target.schema()).setTable(target.table())
                .setTableUuid(ByteString.copyFrom(ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).array()))
                .setSnapshot(snapshot.wire()).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setDatasetSnapshot(scope).build();
        workflow.limit(deadline);
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadIcebergInputMethod(), ReadIcebergInputResponse.parser(), RESPONSE_LIMIT);
        var reply = MetaClient.unary(channel, method, request, REQUEST_LIMIT, workflow);
        if (reply.hasUnavailable()) return new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
        var result = decode(request, reply.getObservation(), deadline);
        if (result.nativeEvidence().isEmpty() || result.membershipSha256().isEmpty() || result.signedRosterSha256().isPresent()
                || result.snapshot().writePolicy().isPresent() || result.rowFilter().isPresent() || !result.members().isEmpty()
                || !columns.equals(result.columns().stream().map(Column::name).toList())
                || result.columns().stream().anyMatch(c -> !c.readable() || c.requiresMask())) {
            throw invalid("Dataset lost its verified historical source, immutable inventory or full field selection");
        }
        return result;
    }

    /** The private namespace is available only under this independently confirmed reader pin. */
    public Result readMaterialization(Target target, UUID tableUuid, Snapshot snapshot,
            MaterializationReaderClient.Request owner, long pinRevision, Map<Integer, String> fields,
            Instant deadline, MetaCallDeadline workflow) {
        var scope = owner.scope();
        if (!scope.tenant().equals(target.tenant()) || !scope.principal().equals(target.principal())
                || scope.authorizationRevision() != target.authorizationRevision()
                || !owner.logical().catalog().equals(target.catalog())
                || !"__pangrova_materializations".equals(target.schema())
                || !target.table().matches("__pangrova_mat_[a-f0-9]{32}")
                || tableUuid.equals(new UUID(0, 0)) || snapshot.snapshotId() <= 0
                || snapshot.writePolicy().isPresent() || pinRevision <= scope.minimumPublicationRevision()
                || fields.isEmpty() || fields.size() > MAX_COLUMNS
                || new HashSet<>(fields.values()).size() != fields.size()) {
            throw new IllegalArgumentException("Missing exact materialization reader and full output roster");
        }
        var selection = org.pangrova.protocol.meta.v1.MaterializationReaderSelection.newBuilder()
                .setCanonicalReaderIntent(ByteString.copyFrom(owner.body())).setPinRevision(pinRevision);
        fields.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            if (entry.getKey() <= 0) throw new IllegalArgumentException("Invalid output field identifier");
            QualityRuleIntentCodec.identifier(entry.getValue(), 256);
            selection.addColumns(org.pangrova.protocol.meta.v1.MaterializationOutputColumn.newBuilder()
                    .setFieldId(entry.getKey()).setName(entry.getValue()).build());
        });
        var request = ReadIcebergInputRequest.newBuilder().setRoute(route).setTenant(target.tenant())
                .setPrincipal(target.principal()).setAuthorizationRevision(target.authorizationRevision())
                .setCatalog(target.catalog()).setCatalogIncarnation(target.incarnation())
                .setCatalogRevision(target.catalogRevision()).setSchema(target.schema()).setTable(target.table())
                .setTableUuid(ByteString.copyFrom(ByteBuffer.allocate(16).putLong(tableUuid.getMostSignificantBits())
                        .putLong(tableUuid.getLeastSignificantBits()).array()))
                .setSnapshot(snapshot.wire()).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setMaterializationReader(selection).build();
        workflow.limit(deadline);
        if (request.getSerializedSize() > REQUEST_LIMIT) {
            throw new IllegalArgumentException("Materialization output roster exceeds the Native read contract");
        }
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadIcebergInputMethod(),
                ReadIcebergInputResponse.parser(), RESPONSE_LIMIT);
        var reply = MetaClient.unary(channel, method, request, REQUEST_LIMIT, workflow);
        if (reply.hasUnavailable()) return new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
        var result = decode(request, reply.getObservation(), deadline);
        var exactFields = result.columns().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                Column::id, Column::name));
        if (result.membershipSha256().isEmpty() || result.signedRosterSha256().isPresent()
                || result.rowFilter().isPresent() || result.columns().stream().anyMatch(c -> !c.readable() || c.requiresMask())
                || !exactFields.equals(fields)) {
            throw invalid("Changed materialization Native output authority");
        }
        workflow.limit(result.expiresAt());
        return result;
    }

    /** Exact no-snapshot metadata from the original accepted foreground DDL.
     * The result has no members and cannot be consumed by a positive scan. */
    public Result readEmptyDeclaration(Target target, Optional<UUID> uuid, Optional<Snapshot> expected,
            SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256,
            Instant deadline, MetaCallDeadline workflow) {
        if (!certificate.equals(owner.coordinatorCertificate())
                || expected.isPresent() && (uuid.isEmpty() || expected.orElseThrow().emptyDeclarationProof().isEmpty())) {
            throw new SecurityException("Empty declaration requires the original Coordinator and exact empty cut");
        }
        var grant=owner.anchor();
        var purpose=org.pangrova.protocol.meta.v1.IcebergEmptyDeclarationSelection.newBuilder()
                .setExecutionId(grant.executionId()).setOwnerId(grant.ownerId())
                .setOwnerIncarnation(grant.ownerIncarnation()).setFence(grant.fencingToken())
                .setCoordinatorCertificateSha256(ByteString.copyFrom(digestBytes(owner.coordinatorCertificate())))
                .setCoordinatorEnrollmentRevision(owner.enrollmentRevision())
                .setAcceptanceSha256(ByteString.copyFrom(digestBytes(acceptanceSha256))).build();
        var builder=ReadIcebergInputRequest.newBuilder().setRoute(route).setTenant(target.tenant())
                .setPrincipal(target.principal()).setAuthorizationRevision(target.authorizationRevision())
                .setCatalog(target.catalog()).setCatalogIncarnation(target.incarnation())
                .setCatalogRevision(target.catalogRevision()).setSchema(target.schema()).setTable(target.table())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setEmptyDeclaration(purpose);
        uuid.ifPresent(value -> builder.setTableUuid(ByteString.copyFrom(ByteBuffer.allocate(16)
                .putLong(value.getMostSignificantBits()).putLong(value.getLeastSignificantBits()).array())));
        expected.ifPresent(value -> builder.setSnapshot(value.wire()));
        var request=builder.build();
        workflow.limit(deadline);
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadIcebergInputMethod(),
                ReadIcebergInputResponse.parser(),RESPONSE_LIMIT);
        var reply=MetaClient.unary(channel,method,request,REQUEST_LIMIT,workflow);
        if (reply.hasUnavailable()) return new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
        var result=decode(request,reply.getObservation(),deadline);
        if (result.snapshot().emptyDeclarationProof().isEmpty()
                || expected.isPresent() && !expected.orElseThrow().equals(result.snapshot())) {
            throw invalid("Changed original empty declaration");
        }
        workflow.limit(result.expiresAt());
        return result;
    }

    private Result read(Target target, Optional<UUID> uuid, Optional<Snapshot> snapshot, Optional<Child> child,
            Instant deadline, MetaCallDeadline workflow, boolean write) {
        workflow.limit(deadline);
        if (snapshot.flatMap(Snapshot::emptyDeclarationProof).isPresent()
                || !write && snapshot.flatMap(Snapshot::writePolicy).isPresent()) {
            throw new IllegalArgumentException("A write-only parent cannot select data");
        }
        var request = ReadIcebergInputRequest.newBuilder().setRoute(route).setTenant(target.tenant())
                .setPrincipal(target.principal()).setAuthorizationRevision(target.authorizationRevision())
                .setCatalog(target.catalog()).setCatalogIncarnation(target.incarnation())
                .setCatalogRevision(target.catalogRevision()).setSchema(target.schema()).setTable(target.table())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        uuid.ifPresent(value -> {
            if (value.equals(new UUID(0, 0))) throw new IllegalArgumentException("Zero table UUID");
            request.setTableUuid(ByteString.copyFrom(ByteBuffer.allocate(16).putLong(value.getMostSignificantBits())
                    .putLong(value.getLeastSignificantBits()).array()));
        });
        snapshot.ifPresent(value -> request.setSnapshot(value.wire()));
        if (write) {
            request.setWrite(IcebergMetadataSelection.getDefaultInstance());
        } else if (child.isEmpty()) {
            request.setSelect(IcebergMetadataSelection.getDefaultInstance());
        } else {
            var owner = child.orElseThrow();
            if (uuid.isEmpty() || snapshot.isEmpty() || !certificate.equals(owner.parent().coordinatorCertificate())) {
                throw new IllegalArgumentException("Quality reads require the original issuer and exact snapshot");
            }
            request.setQuality(owner.wire());
        }
        var original = request.build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadIcebergInputMethod(),
                ReadIcebergInputResponse.parser(), RESPONSE_LIMIT);
        var reply = MetaClient.unary(channel, method, original, REQUEST_LIMIT, workflow);
        if (reply.hasUnavailable()) {
            return new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
        }
        var result = decode(original, reply.getObservation(), deadline);
        workflow.limit(result.expiresAt());
        return result;
    }

    static Input decode(ReadIcebergInputRequest request, IcebergInputObservation value, Instant deadline) {
        requireSelection(request, value);
        var observed = ReadObservationChecks.requireReadCut(request.getRoute(), value.getRoute(),
                value.getApplied(), value.getObservedAt(), deadline);
        var expires = ReadObservationChecks.requireExpiry(observed, value.getObservationExpiresAt(), deadline,
                "Invalid Iceberg input expiry");
        var bytes = value.getTableUuid().asReadOnlyByteBuffer();
        var uuid = new UUID(bytes.getLong(), bytes.getLong());
        if (uuid.equals(new UUID(0, 0))) throw invalid("Missing Iceberg table UUID");
        try {
            var snapshot = snapshot(request, value);
            var metadata = ImmutableRootRefCodec.decodeObject(value.getCanonicalMetadataRef().toByteArray(),
                    Long.MAX_VALUE);
            digestBytes(metadata.contentSha256());
            var fields = columns(value);
            if (snapshot.writePolicy().isPresent() || snapshot.emptyDeclarationProof().isPresent()) {
                requireWriteOnlyFields(value, metadata.revision(), fields);
            }
            var table = new Table(request.getSchema(), request.getTable(), uuid.toString(), value.getTableLocation(),
                    value.getMetadataLocation(), value.hasPreviousMetadataLocation()
                            ? value.getPreviousMetadataLocation() : null,
                    value.getFormatVersion(), snapshot.headRevision());
            var membership = snapshot.writePolicy().isPresent() || snapshot.emptyDeclarationProof().isPresent()
                    ? Optional.<String>empty() : membership(value, metadata.contentSha256());
            if(snapshot.positiveParent().isPresent()){
                var previous=snapshot.positiveParent().orElseThrow();
                var original=IcebergNativeMembershipEvidence.fromAuthorizedSnapshot(previous.canonicalEvidence(),
                        value.getOrdinaryPositiveParent().getAcceptedMembershipSha256(),previous.sourceScope(),value.getTableLocation(),
                        metadata.revision(),snapshot.snapshotId());
                if(!previous.fingerprint().equals(original.originalFingerprint()))throw invalid("Changed original ordinary write parent");
            }
            var members = IcebergReadRoster.decode(value, uuid,
                    new TransferObject(metadata.revision(), metadata.contentSha256()));
            var roster = members.isEmpty() ? Optional.<String>empty() : Optional.of(hex(value.getSignedRosterSha256()));
            return new Input(uuid, table, snapshot, metadata.revision(), metadata.contentSha256(), membership,
                    roster, members, expression(value.hasRowFilter(), value.getRowFilter()), fields,
                    value.getColumnTagRevision(), expires,IcebergNativeMembershipEvidence.select(request,value,metadata.revision()));
        } catch (IOException | IllegalArgumentException malformed) {
            throw invalid("Invalid Iceberg input metadata or policy");
        }
    }

    private static void requireSelection(ReadIcebergInputRequest request, IcebergInputObservation value) {
        if (!value.hasSelection() || !request.equals(value.getSelection()) || value.getTableUuid().size() != 16
                || request.hasTableUuid() && !request.getTableUuid().equals(value.getTableUuid())
                || !value.hasSnapshot() || request.hasSnapshot() && !request.getSnapshot().equals(value.getSnapshot())
                || value.getColumnsCount() == 0 || value.getColumnsCount() > MAX_COLUMNS) {
            throw invalid("Changed Iceberg selection");
        }
    }

    private static Snapshot snapshot(ReadIcebergInputRequest request, IcebergInputObservation value) {
        var header = value.getSnapshot();
        boolean ordinary = value.hasOrdinaryWriteSha256();
        var positive=value.hasOrdinaryPositiveParent() ? Optional.of(new PositiveParent(
                hex(value.getOrdinaryPositiveParent().getAcceptedMembershipSha256()),
                hex(value.getOrdinaryPositiveParent().getAcceptedFingerprintSha256()),
                value.getOrdinaryPositiveParent().getSequenceNumber(),value.getOrdinaryPositiveParent().getCanonicalNativeMembershipEvidence(),request.getRoute().getScopeId())):Optional.<PositiveParent>empty();
        var policy = positive.isPresent() ? Optional.of(hex(value.getOrdinaryPositiveParent().getWritePolicySha256())) : ordinary ? Optional.of(hex(value.getOrdinaryWriteSha256()))
                : value.hasGeneratedWriteSha256() ? Optional.of(hex(value.getGeneratedWriteSha256()))
                : Optional.<String>empty();
        if (policy.isPresent() && (!request.hasWrite() || value.hasRowFilter()
                || value.hasSignedRosterSha256() || value.getMembersCount() != 0
                || header.hasSnapshotId() != value.hasPreviousMetadataLocation()
                || header.hasSnapshotId() && header.getSnapshotId() <= 0
                || ordinary && (header.hasSnapshotId() || value.hasPreviousMetadataLocation()
                        || header.getHeadRevision() != 1))) {
            throw invalid("Mixed or incomplete write-only evidence");
        }
        var empty=value.hasEmptyDeclarationSha256() ? Optional.of(hex(value.getEmptyDeclarationSha256()))
                : Optional.<String>empty();
        if (request.hasEmptyDeclaration()!=empty.isPresent() || empty.isPresent()
                && (header.hasSnapshotId() || value.hasPreviousMetadataLocation() || header.getHeadRevision()!=1
                    || policy.isPresent() || value.hasRowFilter() || value.hasSignedRosterSha256()
                    || value.getMembersCount()!=0 || value.hasNativeMembershipEvidence())) {
            throw invalid("Incomplete no-snapshot declaration evidence");
        }
        return new Snapshot(header.getHeadRevision(), header.hasSnapshotId() ? header.getSnapshotId() : -1,
                hex(header.getHeadSha256()), policy, ordinary,empty,positive);
    }

    private static void requireWriteOnlyFields(IcebergInputObservation value, ExactObjectRevision revision,
            List<Column> fields) {
        var root = value.getTableLocation();
        var provider = org.pangrova.common.file.StorageObjectScope.requireRemoteProvider(root);
        var uri = org.pangrova.common.file.StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT),
                root + "/metadata", value.getMetadataLocation());
        if (value.getFormatVersion() != 2 || provider != revision.provider()
                || fields.stream().anyMatch(field -> !field.readable() || field.requiresMask())
                || !revision.matchesLocation(uri, revision.sizeBytes())) {
            throw invalid("Invalid write-only INSERT policy or metadata");
        }
    }

    private static List<Column> columns(IcebergInputObservation value) {
        var fields = new ArrayList<Column>(value.getColumnsCount());
        var names = new HashSet<String>();
        int previous = 0;
        int total = 0;
        for (var field : value.getColumnsList()) {
            QualityRuleIntentCodec.identifier(field.getName(), 1024);
            if (!field.hasReadable() || field.getFieldId() <= previous || !field.getReadable() && field.hasMask()
                    || !names.add(field.getName().toLowerCase(Locale.ROOT))) {
                throw invalid("Invalid Iceberg field coverage");
            }
            previous = field.getFieldId();
            var tags = new HashMap<String, String>();
            var previousKey = ByteString.EMPTY;
            for (var tag : field.getColumnTagsList()) {
                QualityRuleIntentCodec.identifier(tag.getKey(), 256);
                QualityRuleIntentCodec.identifier(tag.getValue(), 256);
                if (ByteString.unsignedLexicographicalComparator().compare(previousKey, tag.getKeyBytes()) >= 0
                        || ++total > 64) throw invalid("Unordered or excessive Iceberg column tags");
                tags.put(tag.getKey(), tag.getValue());
                previousKey = tag.getKeyBytes();
            }
            fields.add(new Column(previous, field.getName(), field.getReadable(),
                    expression(field.hasMask(), field.getMask()), tags));
        }
        if (!value.hasColumnTagRevision() || value.getColumnTagRevision() < total) {
            throw invalid("Missing or inconsistent Iceberg column tag revision");
        }
        return fields;
    }

    private static Optional<String> membership(IcebergInputObservation value, String metadataSha256) {
        if (value.hasMembershipSha256()) return Optional.of(hex(value.getMembershipSha256()));
        if (!value.hasSignedMetadataSha256()
                || !hex(value.getSignedMetadataSha256()).equals(metadataSha256)
                || !signedHead(value).equals(value.getSnapshot().getHeadSha256())) {
            throw invalid("Invalid signed Iceberg metadata commitment");
        }
        return Optional.empty();
    }

    static ByteString signedHead(IcebergInputObservation value) {
        var request = value.getSelection();
        var body = SourceCatalogIntentCodec.encode(out -> {
            for (String field : List.of(request.getTenant(), request.getCatalog(), request.getCatalogIncarnation(),
                    request.getSchema(), request.getTable())) {
                SourceCatalogIntentCodec.text(out, field, 1024);
            }
            out.writeLong(request.getCatalogRevision());
            value.getTableUuid().writeTo(out);
            SourceCatalogIntentCodec.text(out, value.getTableLocation(), MAX_LOCATION_BYTES);
            SourceCatalogIntentCodec.text(out, value.getMetadataLocation(), MAX_LOCATION_BYTES);
            out.writeBoolean(value.hasPreviousMetadataLocation());
            if (value.hasPreviousMetadataLocation()) {
                SourceCatalogIntentCodec.text(out, value.getPreviousMetadataLocation(), MAX_LOCATION_BYTES);
            }
            out.writeByte(value.getFormatVersion());
            var head = value.getSnapshot().getHeadRevision();
            out.writeLong(value.getColumnTagRevision() == 0 ? head : head | Long.MIN_VALUE);
            if (value.getColumnTagRevision() > 0) {
                out.writeLong(value.getColumnTagRevision());
                out.writeByte(value.getColumnsList().stream().mapToInt(c -> c.getColumnTagsCount()).sum());
                for (var column : value.getColumnsList()) {
                    for (var tag : column.getColumnTagsList()) {
                        out.writeInt(column.getFieldId());
                        SourceCatalogIntentCodec.text(out, tag.getKey(), 256);
                        SourceCatalogIntentCodec.text(out, tag.getValue(), 256);
                    }
                }
            }
            out.writeLong(value.getSnapshot().getSnapshotId());
            value.getCanonicalMetadataRef().writeTo(out);
            if (value.hasSignedRosterSha256()) value.getSignedRosterSha256().writeTo(out);
        });
        return ByteString.copyFrom(SourceCatalogIntentCodec.hash(
                SourceCatalogIntentCodec.ascii("PANGROVA-SIGNED-ICEBERG-INPUT-V1\0"), body));
    }

    private static Optional<String> expression(boolean present, String value) {
        if (!present) return Optional.empty();
        SourceBootstrapCodec.policyText(value);
        return Optional.of(value);
    }

    private static String hex(ByteString digest) {
        SourceAuthorityChecks.requireNonzeroDigest(digest.toByteArray(), "Iceberg commitment");
        return HexFormat.of().formatHex(digest.toByteArray());
    }
}
