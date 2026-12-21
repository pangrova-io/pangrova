package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.enums.SourceScalarIndexKind;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceScalarIndexCandidate.IndexMember;
import org.pangrova.protocol.catalog.LanceScalarIndexCandidate.Output;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceScalarIndexKind;
import org.pangrova.protocol.v2.LanceScalarIndexMemberFact;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutRequest;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutResult;
import org.pangrova.protocol.v2.LanceScalarIndexObserveRequest;
import org.pangrova.protocol.v2.LanceScalarIndexObserveResult;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareRequest;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareResult;
import org.pangrova.protocol.v2.LanceScalarIndexRetireRequest;
import org.pangrova.protocol.v2.LanceScalarIndexRetireResult;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Canonical private index protocol. JDBC uses typed projections of the original wire,
 * not a second JSON representation, and only the actual Worker result may join an invocation.
 */
@Internal
public final class LanceScalarIndexEvidence {
    private LanceScalarIndexEvidence() {}

    /** Binds the original full-coverage observation without adding host evidence to the connector ABI. */
    public static LanceCompactionAuthority.StageSource bindOriginalBTree(
            LanceCompactionAuthority.StageSource original, AcceptedCoverage coverage) {
        return original.withOriginalBTree(coverage);
    }

    /** The actual original execution and selected Worker, as frozen in its canonical request. */
    public record Lease(String ownerId, String ownerIncarnation, long ownerToken, long controlEpoch, long deadlineMs) {
        public Lease {
            if (ownerId.isBlank() || ownerIncarnation.isBlank() || ownerToken <= 0
                    || controlEpoch <= 0 || deadlineMs <= 0) {
                throw new IllegalArgumentException("Original index invocation lacks its execution lease");
            }
        }

        private ExecutionOwnerIdentity wire() {
            return ExecutionOwnerIdentity.newBuilder().setOwnerId(ownerId).setOwnerIncarnation(ownerIncarnation)
                    .setFencingToken(ownerToken).build();
        }

        private static Lease from(ExecutionOwnerIdentity owner, long epoch, long deadline) {
            return new Lease(owner.getOwnerId(), owner.getOwnerIncarnation(), owner.getFencingToken(), epoch, deadline);
        }
    }

    public record Worker(String id, String admissionDomainId, String incarnationId) {
        public Worker {
            if (id.isBlank() || !UUID.fromString(admissionDomainId).toString().equals(admissionDomainId)
                    || !UUID.fromString(incarnationId).toString().equals(incarnationId)) {
                throw new IllegalArgumentException("Original index invocation requires its actual registered Worker");
            }
        }

        private WorkerExecutionIdentity wire() {
            return WorkerExecutionIdentity.newBuilder().setAdmissionDomainId(admissionDomainId)
                    .setIncarnationId(incarnationId).build();
        }

        private static Worker from(String id, WorkerExecutionIdentity identity) {
            return new Worker(id, identity.getAdmissionDomainId(), identity.getIncarnationId());
        }
    }

    public static final class Request {
        private final LanceScalarIndexProposal proposal;
        private final LanceScalarIndexPrepareRequest wire;

        private Request(LanceScalarIndexProposal proposal, LanceScalarIndexPrepareRequest wire) {
            this.proposal = proposal;
            this.wire = wire;
        }

        public LanceScalarIndexProposal proposal() { return proposal; }
        public SourcePublicationReservation reservation() { return proposal.reservation(); }
        public Lease lease() {
            return Lease.from(wire.getExecutionOwner(), wire.getControlEpoch(), wire.getDeadlineEpochMs());
        }
        public Worker worker() { return Worker.from(wire.getTargetWorkerId(), wire.getTargetWorker()); }
        public long timestampNanos() { return wire.getTimestampEpochNanos(); }
        public byte[] bytes() { return wire.toByteArray(); }
        public byte[] digest() { return sha(bytes()); }
        public LanceScalarIndexPrepareRequest wire() { return wire; }
    }

    /** Build only from the original accepted data proposal and selected existing Worker. */
    public static Request request(LanceScalarIndexProposal proposal, CatalogExecutionBinding catalog,
            SecurityContext security, Lease lease, Worker worker, long timestamp) {
        requireCatalog(proposal, catalog, security);
        if (timestamp <= 0) throw new IllegalArgumentException("Original index requires its immutable SDK timestamp");
        var root = proposal.source().table().datasetUri();
        var closure = proposal.closure();
        var receipts = LancePartitionReadReceipts.newBuilder()
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(root, closure.manifest()))
                .setSelectedMembershipSha256(checksum(closure.dataMembershipSha256()))
                .setCompleteDataObjects(closure.dataObjects())
                .setCompleteMembershipSha256(checksum(closure.dataMembershipSha256()));
        proposal.sourceData().forEach(data -> receipts.addObjects(
                NativeDatasetReadReceiptCodec.encodeObject(root, data)));
        var wire = LanceScalarIndexPrepareRequest.newBuilder().setCatalog(catalog).setSecurity(security)
                .setExecutionId(proposal.executionId()).setExecutionOwner(lease.wire())
                .setControlEpoch(lease.controlEpoch())
                .setDeadlineEpochMs(lease.deadlineMs()).setAcceptedSource(SourceSnapshotCodec.encode(
                        proposal.source().reference(), catalog))
                .setExactReceipts(receipts).setProposalFingerprint(proposal.fingerprint())
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setTimestampEpochNanos(timestamp).setStableFieldId(proposal.fieldId())
                .setFieldName(proposal.fieldName())
                .setIndexName(proposal.indexName()).setKind(wireKind(proposal.kind()))
                .setSourceReadBudgetBytes(proposal.budget().sourceReadBytes())
                .setIndexWriteBudgetBytes(proposal.budget().indexBytes())
                .setMaximumIndexMembers(proposal.budget().indexMembers())
                .setMetadataBudgetBytes(proposal.budget().metadataBytes())
                .setTargetWorkerId(worker.id()).setTargetWorker(worker.wire())
                .setExpectedRows(proposal.target().rows());
        if (!proposal.sdkFragments().isEmpty()) {
            wire.addAllSdkFragments(LanceSdkScalarIndexRosterWire.encodeScope(proposal.sdkFragments()));
            proposal.sdkResidual().ifPresent(fragment -> wire.setSdkResidualFragment(
                    org.pangrova.protocol.v2.LanceScalarIndexSdkFragment.newBuilder()
                            .setFragmentId((int) fragment.id()).setVisibleRows(fragment.rows())));
        } else if (proposal.segmentCount() == 2) {
            wire.setSecondSegmentUuid(proposal.segmentIds().stream().filter(id -> !id.equals(proposal.indexId()))
                    .findFirst().orElseThrow().toString());
        }
        return new Request(proposal, wire.build());
    }

    /** Reopen the exact canonical bytes retained before original SDK dispatch. */
    public static Request reopenRequest(LanceScalarIndexProposal proposal, byte[] bytes) {
        try {
            var actual = LanceScalarIndexPrepareRequest.parseFrom(bytes);
            var expected = request(proposal, actual.getCatalog(), actual.getSecurity(),
                    Lease.from(actual.getExecutionOwner(), actual.getControlEpoch(), actual.getDeadlineEpochMs()),
                    Worker.from(actual.getTargetWorkerId(), actual.getTargetWorker()), actual.getTimestampEpochNanos());
            if (!actual.equals(expected.wire()) || !java.util.Arrays.equals(bytes, expected.bytes())) {
                throw new IllegalArgumentException("Stored index request differs from the original exact proposal");
            }
            return expected;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored original index request is malformed", malformed);
        }
    }

    /** Recover the original admitted layout from durable bytes, never from a Worker command or current settings. */
    public static LanceScalarIndexProposal reopenProposal(LanceScalarIndexProposal base, String fingerprint,
            byte[] originalBytes) {
        try {
            var original = LanceScalarIndexPrepareRequest.parseFrom(originalBytes);
            var exact = original.getSdkFragmentsCount() == 0 ? base.forRecordedFingerprint(fingerprint)
                    : base.sdkFragments().isEmpty()
                            ? base.withSdkFragments(LanceSdkScalarIndexRosterWire.requireOriginalScope(original),
                                    LanceSdkScalarIndexRosterWire.residualFragment(original))
                            : base;
            if (!Sha256Digests.equalSha256(exact.fingerprint(), fingerprint)) {
                throw new IllegalArgumentException("Stored scalar index layout differs from the issued fingerprint");
            }
            return reopenRequest(exact, originalBytes).proposal();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored index layout is malformed", malformed);
        }
    }

    static LanceScalarIndexKind wireKind(SourceScalarIndexKind kind) {
        return switch (kind) {
            case BTREE -> LanceScalarIndexKind.LANCE_SCALAR_INDEX_KIND_BTREE;
        };
    }

    static SourceScalarIndexKind sourceKind(LanceScalarIndexKind kind) {
        return switch (kind) {
            case LANCE_SCALAR_INDEX_KIND_BTREE -> SourceScalarIndexKind.BTREE;
            case LANCE_SCALAR_INDEX_KIND_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("Unsupported source scalar index kind " + kind);
        };
    }

    private static void requireCatalog(LanceScalarIndexProposal proposal, CatalogExecutionBinding catalog,
            SecurityContext security) {
        var deployment = proposal.source().reference().deployment();
        if (!"lance".equals(catalog.getConnectorProvider())
                || !deployment.catalog().equals(catalog.getCatalogName())
                || !deployment.incarnation().equals(catalog.getCatalogIncarnationId())
                || deployment.revision() != catalog.getCatalogRevision()
                || !proposal.principal().equals(security.getPrincipal())
                || !proposal.source().table().key().tenant().equals(security.getTenantId())
                || !catalog.getUnknownFields().asMap().isEmpty() || !security.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Index request differs from its original catalog and principal");
        }
    }

    public static final class Prepared {
        private final Request request;
        private final LanceScalarIndexPrepareResult wire;
        private final LanceScalarIndexCandidate candidate;

        private Prepared(Request request, LanceScalarIndexPrepareResult wire, LanceScalarIndexCandidate candidate) {
            this.request = request;
            this.wire = wire;
            this.candidate = candidate;
        }

        public Request request() { return request; }
        public LanceScalarIndexCandidate candidate() { return candidate; }
        public LanceScalarIndexPrepareResult wire() { return wire; }
        public byte[] bytes() { return wire.toByteArray(); }
        public byte[] digest() { return sha(bytes()); }
    }

    /** The original actual joined SDK output, never an already accepted snapshot. */
    public static Prepared prepared(Request request, LanceScalarIndexPrepareResult actual) {
        var proposal = request.proposal();
        var members = actual.getIndexMembersList().stream()
                .map(member -> new IndexMember(member.getRelativePath(), member.getSizeBytes(),
                        requireDigest(member.getContentSha256()))).toList();
        var roster = proposal.sdkFragments().isEmpty() ? Optional.<LanceSdkScalarIndexRoster.Joined>empty()
                : Optional.of(LanceSdkScalarIndexRosterWire.requireJoined(request.wire(),
                        actual.getSdkSegmentsList(), members));
        var candidate = new LanceScalarIndexCandidate(proposal, UUID.fromString(actual.getIndexUuid()),
                UUID.fromString(actual.getTransactionUuid()), actual.getStableFieldId(), actual.getIndexedRows(),
                actual.getManifestBytes(), actual.getTransactionBytes(), members, roster);
        var expected = LanceScalarIndexPrepareResult.newBuilder().setProposalFingerprint(proposal.fingerprint())
                .setPrepareRequestSha256(checksum(request.digest()))
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setStableFieldId(proposal.fieldId()).setIndexedRows(proposal.indexedRows())
                .setManifestBytes(candidate.manifest())
                .setManifestSha256(ProtocolChecksums.sha256(candidate.manifest()))
                .setTransactionBytes(candidate.transaction())
                .setTransactionSha256(ProtocolChecksums.sha256(candidate.transaction())).setSdkJoined(true);
        candidate.indexMembers().forEach(member -> expected.addIndexMembers(member(member)));
        if (roster.isPresent()) {
            expected.addAllSdkSegments(actual.getSdkSegmentsList());
        }
        if (!actual.equals(expected.build())) {
            throw new IllegalArgumentException("Original index SDK output differs from its immutable proposal");
        }
        return new Prepared(request, actual, candidate);
    }

    /** Reopen the actual original SDK result without issuing another build. */
    public static Prepared reopenPrepared(Request request, byte[] bytes) {
        try {
            var response = prepared(request, LanceScalarIndexPrepareResult.parseFrom(bytes));
            if (!java.util.Arrays.equals(bytes, response.bytes())) {
                throw new IllegalArgumentException("Stored index SDK result is not its original canonical bytes");
            }
            return response;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored original index result is malformed", malformed);
        }
    }

    private static LanceScalarIndexMemberFact member(IndexMember fact) {
        return LanceScalarIndexMemberFact.newBuilder().setRelativePath(fact.relativePath()).setSizeBytes(fact.bytes())
                .setContentSha256(checksum(fact.sha256())).build();
    }

    /** One original V192 physical output, after the actual immutable provider receipt was independently verified. */
    public record Verified(ExactReceipt manifest, ExactReceipt transaction, List<ExactReceipt> indexMembers) {
        public Verified {
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(transaction);
            indexMembers = List.copyOf(indexMembers);
        }
    }

    /** All original physical outputs, in the same closed SDK member order followed by transaction/manifest. */
    public static Verified requireVerified(Prepared prepared, List<ExactReceipt> outputs) {
        var expected = prepared.candidate().outputs();
        if (outputs.size() != expected.size()) {
            throw new IllegalArgumentException("Original index output set is incomplete");
        }
        var root = prepared.request().proposal().source().table().datasetUri();
        var index = new ArrayList<ExactReceipt>();
        ExactReceipt manifest = null;
        ExactReceipt transaction = null;
        for (int i = 0; i < expected.size(); i++) {
            var selected = expected.get(i);
            var receipt = outputs.get(i);
            if (!selected.verified(root, receipt.revision(), receipt.sha256()).equals(receipt)) {
                throw new IllegalArgumentException("Original index version differs from its candidate output");
            }
            switch (selected.role()) {
                case INDEX -> index.add(receipt);
                case MANIFEST -> {
                    manifest = receipt;
                }
                case TRANSACTION -> {
                    transaction = receipt;
                }
                default -> throw new IllegalStateException("Unknown original index output role");
            }
        }
        return new Verified(manifest, transaction, index);
    }

    /** Exact request for the original Worker to transfer or reopen its one actual closed SDK member. */
    public static LanceScalarIndexMemberPutRequest memberPut(Prepared prepared, UUID reservation, int ordinal,
            Lease lease, Optional<ExactObjectRevision> acknowledged) {
        var members = prepared.candidate().indexMembers();
        if (ordinal < 0 || ordinal >= members.size()) {
            throw new IllegalArgumentException("Original index member ordinal is outside its closure");
        }
        var body = LanceScalarIndexMemberPutRequest.newBuilder().setOriginal(prepared.request().wire())
                .setPrepareResponseSha256(checksum(prepared.digest())).setReservationId(reservation.toString())
                .setOrdinal(ordinal).setMember(member(members.get(ordinal)))
                .setExecutionOwner(lease.wire()).setControlEpoch(lease.controlEpoch())
                .setDeadlineEpochMs(lease.deadlineMs());
        if (acknowledged.isPresent()) {
            var exact = acknowledged.orElseThrow();
            var output = prepared.candidate().outputs().get(ordinal);
            output.verified(prepared.request().proposal().source().table().datasetUri(), exact, output.sha256());
            body.setAcknowledgedRevision(ObjectRevisionCodec.encode(exact));
        }
        return body.build();
    }

    /** An actual provider acknowledgement is separate from the original SDK payload joining. */
    public record MemberAcknowledgement(ExactReceipt receipt, boolean sdkJoined) {}

    /** Validate the actual receipt even if the original body owner has not yet joined. */
    public static MemberAcknowledgement requireMemberPut(Prepared prepared, LanceScalarIndexMemberPutRequest request,
            LanceScalarIndexMemberPutResult actual) {
        var acknowledged = request.hasAcknowledgedRevision()
                ? Optional.of(ObjectRevisionCodec.decode(request.getAcknowledgedRevision()))
                : Optional.<ExactObjectRevision>empty();
        var expected = memberPut(prepared, UUID.fromString(request.getReservationId()), request.getOrdinal(),
                Lease.from(request.getExecutionOwner(), request.getControlEpoch(), request.getDeadlineEpochMs()),
                acknowledged);
        if (!expected.equals(request) || !actual.getProposalFingerprint().equals(
                prepared.request().proposal().fingerprint())
                || !actual.getPrepareResponseSha256().equals(checksum(prepared.digest()))
                || !actual.getReservationId().equals(request.getReservationId())
                || actual.getOrdinal() != request.getOrdinal()
                || !actual.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Original index member acknowledgement differs");
        }
        var returned = ObjectRevisionCodec.decode(actual.getRevision());
        if (acknowledged.filter(value -> !value.equals(returned)).isPresent()) {
            throw new IllegalArgumentException("Original reopened index acknowledgement changed its exact version");
        }
        Output target = prepared.candidate().outputs().get(request.getOrdinal());
        var receipt = target.verified(prepared.request().proposal().source().table().datasetUri(),
                returned, requireDigest(actual.getContentSha256()));
        return new MemberAcknowledgement(receipt, actual.getSdkJoined());
    }

    public static final class Observe {
        private final Prepared prepared;
        private final Verified verified;
        private final LanceScalarIndexObserveRequest wire;

        private Observe(Prepared prepared, Verified verified, LanceScalarIndexObserveRequest wire) {
            this.prepared = prepared;
            this.verified = verified;
            this.wire = wire;
        }

        public Prepared prepared() { return prepared; }
        public Verified verified() { return verified; }
        public Lease lease() {
            return Lease.from(wire.getExecutionOwner(), wire.getControlEpoch(), wire.getDeadlineEpochMs());
        }
        public Worker worker() { return Worker.from(wire.getObserverWorkerId(), wire.getObserverWorker()); }
        public LanceScalarIndexObserveRequest wire() { return wire; }
        public byte[] bytes() { return wire.toByteArray(); }
        public byte[] digest() { return sha(bytes()); }
    }

    /** Independent original readback, after every V192 immutable receipt is durably verified. */
    public static Observe observe(Prepared prepared, Verified verified, Lease lease, Worker observer,
            long objectReadBudget) {
        var outputs = new ArrayList<ExactReceipt>(verified.indexMembers());
        outputs.add(verified.transaction());
        outputs.add(verified.manifest());
        var canonical = requireVerified(prepared, outputs);
        var proposal = prepared.request().proposal();
        long required = proposal.closure().manifest().revision().sizeBytes();
        for (var data : proposal.sourceData()) required = Math.addExact(required, data.revision().sizeBytes());
        for (var output : outputs) required = Math.addExact(required, output.revision().sizeBytes());
        var grant = proposal.budget();
        long maximum = Math.addExact(Math.addExact(grant.sourceReadBytes(), grant.indexBytes()),
                grant.metadataBytes());
        if (objectReadBudget < required || objectReadBudget > maximum) {
            throw new IllegalArgumentException(
                    "Independent index observation requires its explicit original read budget");
        }
        var root = proposal.source().table().datasetUri();
        var wire = LanceScalarIndexObserveRequest.newBuilder().setOriginal(prepared.request().wire())
                .setPrepareResponseSha256(checksum(prepared.digest()))
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(root, canonical.manifest()))
                .setTransaction(NativeDatasetReadReceiptCodec.encodeObject(root, canonical.transaction()))
                .setExecutionOwner(lease.wire()).setControlEpoch(lease.controlEpoch())
                .setDeadlineEpochMs(lease.deadlineMs())
                .setObserverWorkerId(observer.id()).setObserverWorker(observer.wire())
                .setObjectReadBudgetBytes(objectReadBudget);
        canonical.indexMembers().forEach(receipt ->
                wire.addIndexMembers(NativeDatasetReadReceiptCodec.encodeObject(root, receipt)));
        wire.addAllSdkSegments(prepared.wire().getSdkSegmentsList());
        return new Observe(prepared, canonical, wire.build());
    }

    /** Restore the original exact observation request without inventing another observer or deadline. */
    public static Observe reopenObserve(Prepared prepared, Verified verified, byte[] bytes) {
        try {
            var actual = LanceScalarIndexObserveRequest.parseFrom(bytes);
            var expected = observe(prepared, verified,
                    Lease.from(actual.getExecutionOwner(), actual.getControlEpoch(), actual.getDeadlineEpochMs()),
                    Worker.from(actual.getObserverWorkerId(), actual.getObserverWorker()),
                    actual.getObjectReadBudgetBytes());
            if (!expected.wire().equals(actual) || !java.util.Arrays.equals(bytes, expected.bytes())) {
                throw new IllegalArgumentException("Stored index observation differs from its original exact outputs");
            }
            return expected;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored original index observation is malformed", malformed);
        }
    }

    /** Independently observed official manifest and exact complete immutable DATA+INDEX closure. */
    public record Observed(Observe original, List<ExactReceipt> members, String membershipSha256,
            LanceScalarIndexObserveResult wire) {
        public Observed {
            members = List.copyOf(members);
        }

        public byte[] bytes() { return wire.toByteArray(); }
        public byte[] digest() { return sha(bytes()); }
    }

    /** Compare the actual independently joined SDK observation, not a synthetic/caller-reported visibility ACK. */
    public static Observed observed(Observe original, LanceScalarIndexObserveResult actual) {
        var proposal = original.prepared().request().proposal();
        var root = proposal.source().table().datasetUri();
        var verified = original.verified();
        var members = new ArrayList<>(proposal.sourceData());
        members.addAll(verified.indexMembers());
        members.sort(Comparator.comparing(ExactReceipt::uri));
        var scope = new CatalogObjectMembership.Scope(proposal.source().reference().exactRevisionScopeSha256(), root);
        var required = members.stream().map(receipt -> new CatalogObjectMembership.Required(
                receipt.uri(), receipt.revision().sizeBytes())).iterator();
        var membership = CatalogObjectMembership.verifyExact(scope, required, members.iterator()).digest(scope);
        var expected = LanceScalarIndexObserveResult.newBuilder().setProposalFingerprint(proposal.fingerprint())
                .setObserveRequestSha256(checksum(original.digest()))
                .setPrepareResponseSha256(checksum(original.prepared().digest()))
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setStableFieldId(proposal.fieldId()).setFieldName(proposal.fieldName())
                .setIndexName(proposal.indexName())
                .setKind(wireKind(proposal.kind())).setIndexedRows(proposal.indexedRows())
                .setCompleteCoverage(proposal.sdkResidual().isEmpty())
                .setManifestSha256(checksum(verified.manifest().sha256()))
                .setTransactionSha256(checksum(verified.transaction().sha256()))
                .setCompleteMembershipSha256(checksum(membership)).setSdkJoined(true);
        original.prepared().candidate().sdkRoster().ifPresent(roster -> {
            expected.setSdkRosterSha256(checksum(roster.sha256()));
            if (proposal.sdkResidual().isPresent()) {
                var ids = roster.segments().stream().map(LanceSdkScalarIndexRoster.Segment::sdkId).toList();
                expected.setResidualCoverageSha256(checksum(LanceSdkScalarIndexRosterWire.residualCoverageSha256(
                        original.prepared().request().wire(),
                        expected.getManifestSha256().getDigest().toByteArray(), ids)));
            }
        });
        proposal.sourceData().forEach(receipt ->
                expected.addOriginalDataMembers(NativeDatasetReadReceiptCodec.encodeObject(root, receipt)));
        verified.indexMembers().forEach(receipt ->
                expected.addIndexMembers(NativeDatasetReadReceiptCodec.encodeObject(root, receipt)));
        if (!expected.build().equals(actual)) {
            throw new IllegalArgumentException(
                    "Official index observation differs from the original complete exact cohort");
        }
        return new Observed(original, members, membership, actual);
    }

    /** Retire only the original local stage, using the exact already joined authoritative observation. */
    public static LanceScalarIndexRetireRequest retire(Observed observed, Lease current) {
        var canonical = reopenObserved(observed.original(), observed.bytes());
        return LanceScalarIndexRetireRequest.newBuilder().setObservation(canonical.original().wire())
                .setObserved(canonical.wire()).setObservationResponseSha256(checksum(canonical.digest()))
                .setExecutionOwner(current.wire()).setControlEpoch(current.controlEpoch())
                .setDeadlineEpochMs(current.deadlineMs()).build();
    }

    /** Require the actual same-stage retirement acknowledgement, not an inferred provider deletion. */
    public static void requireRetired(Observed observed, LanceScalarIndexRetireResult actual) {
        var original = observed.original();
        var expected = LanceScalarIndexRetireResult.newBuilder()
                .setProposalFingerprint(original.prepared().request().proposal().fingerprint())
                .setPrepareResponseSha256(checksum(original.prepared().digest()))
                .setObservationResponseSha256(checksum(observed.digest())).setSdkRetired(true).build();
        if (!actual.equals(expected)) {
            throw new IllegalStateException("Original local scalar index stage retirement is unconfirmed");
        }
    }

    /** Reopen only the exact independently joined canonical bytes retained by the original owner. */
    public static Observed reopenObserved(Observe original, byte[] bytes) {
        try {
            var value = observed(original, LanceScalarIndexObserveResult.parseFrom(bytes));
            if (!java.util.Arrays.equals(bytes, value.bytes())) {
                throw new IllegalArgumentException("Stored index observation response is not its canonical bytes");
            }
            return value;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored original index observation response is malformed", malformed);
        }
    }

    /**
     * Reproject an already authenticated durable observation from an accepted
     * publication. This is not permission to select or pin another snapshot.
     */
    public static List<UUID> acceptedSegments(AcceptedSourceSnapshot accepted, int fieldId, String field,
            byte[] observationBytes, byte[] resultBytes) {
        return acceptedCompleteCoverage(accepted, fieldId, field, observationBytes, resultBytes).segments();
    }

    /** Recover the original complete contributor and its versioned index members together. */
    public static AcceptedCoverage acceptedCompleteCoverage(AcceptedSourceSnapshot accepted, int fieldId, String field,
            byte[] observationBytes, byte[] resultBytes) {
        return acceptedCoverage(accepted, fieldId, field, observationBytes, resultBytes, false);
    }

    /** Inspect the persisted typed outcome; admission also verifies the full observation below. */
    public static boolean isResidualObservation(byte[] stored) {
        if (stored == null || stored.length > LanceScalarIndexCommandProof.MAX_BODY_BYTES) {
            throw new IllegalArgumentException("Scalar publication lacks its bounded original observation");
        }
        try {
            return LanceScalarIndexObserveResult.parseFrom(stored).hasResidualCoverageSha256();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored accepted scalar observation is malformed", malformed);
        }
    }

    public static AcceptedCoverage acceptedResidualCoverage(AcceptedSourceSnapshot accepted, int fieldId, String field,
            byte[] observationBytes, byte[] resultBytes) {
        return acceptedCoverage(accepted, fieldId, field, observationBytes, resultBytes, true);
    }

    /** Reconcile the terminal maintenance seal with the independently reopened successor receipts. */
    public static AcceptedCoverage acceptedRemappedCoverage(AcceptedSourceSnapshot accepted,
            LanceCompactionFinalJoin.RemappedIndex roster, List<ExactReceipt> retained, String digest) {
        var scope = new CatalogObjectMembership.Scope(accepted.exactRevisionScopeSha256(), accepted.datasetUri());
        var members = LanceCompactionIndexCandidate.orderedMembers(accepted.datasetUri(),
                roster.successor(), roster.members());
        var actual = retained.stream().map(receipt -> new MaintenanceStageObjectAuthority.Output(
                receipt.uri(), receipt.revision().sizeBytes(), receipt.sha256())).toList();
        if (!accepted.datasetUri().startsWith("s3://") || roster.successor().equals(new UUID(0, 0))
                || !members.equals(actual)) {
            throw new IllegalArgumentException("Remapped BTree differs from its original reserved members");
        }
        var required = members.stream().map(member -> new Required(member.uri(), member.bytes()));
        var verified = CatalogObjectMembership.verifyExact(scope, required.iterator(), retained.iterator());
        if (!Sha256Digests.equalSha256(digest, verified.digest(scope))) {
            throw new IllegalStateException("Remapped BTree differs from the observed successor revisions");
        }
        return new AcceptedCoverage(SourceRetentionIdentity.from(accepted), roster.fieldId(),
                List.of(roster.successor()), ByteString.EMPTY, retained);
    }

    public static final class AcceptedCoverage {
        private final SourceRetentionIdentity publication;
        private final int fieldId;
        private final List<UUID> segments;
        private final ByteString residualSha256;
        private final List<ExactReceipt> indexMembers;

        private AcceptedCoverage(SourceRetentionIdentity publication, int fieldId, List<UUID> segments,
                ByteString residualSha256, List<ExactReceipt> indexMembers) {
            this.publication = publication;
            this.fieldId = fieldId;
            this.segments = List.copyOf(segments);
            this.residualSha256 = residualSha256;
            this.indexMembers = List.copyOf(indexMembers);
        }

        SourceRetentionIdentity publication() { return publication; }
        public int fieldId() { return fieldId; }
        public List<UUID> segments() { return segments; }
        public ByteString residualSha256() { return residualSha256; }
        public List<ExactReceipt> indexMembers() { return indexMembers; }

        public List<Required> requiredMembers() {
            return indexMembers.stream()
                    .map(member -> new Required(member.uri(), member.revision().sizeBytes())).toList();
        }

        /** Check the independently reopened accepted closure before granting any read or rewrite hold. */
        public void requireOriginalMembers(List<ExactReceipt> retained) {
            if (!indexMembers.equals(retained)) {
                throw new IllegalStateException("Accepted BTree members differ from the original observed versions");
            }
        }
    }

    private static AcceptedCoverage acceptedCoverageResult(AcceptedSourceSnapshot accepted, List<UUID> segments,
            ByteString residual, LanceScalarIndexObserveResult result) {
        var scope = new CatalogObjectMembership.Scope(accepted.exactRevisionScopeSha256(), accepted.datasetUri());
        int count = result.getIndexMembersCount();
        if (count == 0 || count > LanceScalarIndexProposal.MAX_MEMBERS) {
            throw new IllegalArgumentException("Accepted BTree lacks its bounded observed member inventory");
        }
        var members = result.getIndexMembersList().stream()
                .map(wire -> NativeDatasetReadReceiptCodec.decodeObject(accepted.datasetUri(), wire))
                .sorted(Comparator.comparing(ExactReceipt::uri)).toList();
        long bytes = 0;
        String prior = "";
        for (var member : members) {
            var receipt = member.toMembershipReceipt(scope);
            bytes = Math.addExact(bytes, receipt.bytes());
            if (receipt.bytes() <= 0 || bytes > LanceScalarIndexProposal.MAX_INDEX_BYTES
                    || prior.equals(receipt.uri())) {
                throw new IllegalArgumentException("Accepted BTree has invalid observed member extents");
            }
            prior = receipt.uri();
        }
        return new AcceptedCoverage(SourceRetentionIdentity.from(accepted), result.getStableFieldId(),
                segments, residual, members);
    }

    private static AcceptedCoverage acceptedCoverage(AcceptedSourceSnapshot accepted, int fieldId, String field,
            byte[] observationBytes, byte[] resultBytes, boolean residual) {
        if (observationBytes == null || resultBytes == null
                || observationBytes.length > LanceScalarIndexCommandProof.MAX_BODY_BYTES
                || resultBytes.length > LanceScalarIndexCommandProof.MAX_BODY_BYTES) {
            throw new IllegalArgumentException("Scalar publication lacks its bounded original observation");
        }
        try {
            var request = LanceScalarIndexObserveRequest.parseFrom(observationBytes);
            var result = LanceScalarIndexObserveResult.parseFrom(resultBytes);
            var original = request.getOriginal();
            var previous = SourceSnapshotCodec.decode(original.getAcceptedSource(), original.getCatalog());
            var manifest = request.getManifest();
            if (!java.util.Arrays.equals(observationBytes, request.toByteArray())
                    || !java.util.Arrays.equals(resultBytes, result.toByteArray())
                    || !previous.deployment().catalog().equals(accepted.deployment().catalog())
                    || !previous.deployment().incarnation().equals(accepted.deployment().incarnation())
                    || previous.deployment().revision() != accepted.acceptedOriginRevision()
                    || !previous.tenant().equals(accepted.tenant()) || !previous.tableId().equals(accepted.tableId())
                    || previous.generation() != accepted.generation()
                    || !previous.datasetUri().equals(accepted.datasetUri())
                    || !previous.exactRevisionScopeSha256().equals(accepted.exactRevisionScopeSha256())
                    || !java.security.MessageDigest.isEqual(previous.schemaSha256(), accepted.schemaSha256())
                    || previous.version() != accepted.version() - 1
                    || !original.getProposalFingerprint().equals(accepted.membershipId())
                    || !result.getProposalFingerprint().equals(accepted.membershipId())
                    || !manifest.getRelativePath().equals(accepted.manifestRelativePath())
                    || manifest.getRevision().getSizeBytes() != accepted.manifestSize()
                    || !manifest.getContentSha256().equals(checksum(accepted.manifestSha256()))
                    || !result.getManifestSha256().equals(manifest.getContentSha256())
                    || !result.getTransactionSha256().equals(request.getTransaction().getContentSha256())
                    || !result.getObserveRequestSha256().equals(checksum(sha(observationBytes)))
                    || !result.getPrepareResponseSha256().equals(request.getPrepareResponseSha256())
                    || !result.getIndexUuid().equals(original.getIndexUuid())
                    || !result.getTransactionUuid().equals(original.getTransactionUuid())
                    || original.getStableFieldId() != fieldId || result.getStableFieldId() != fieldId
                    || !original.getFieldName().equals(field) || !result.getFieldName().equals(field)
                    || !result.getIndexName().equals(original.getIndexName())
                    || original.getKind() != LanceScalarIndexKind.LANCE_SCALAR_INDEX_KIND_BTREE
                    || result.getKind() != original.getKind()
                    || original.getExpectedRows() <= 0
                    || result.getIndexedRows() <= 0
                    || original.hasSdkResidualFragment() != residual || result.hasResidualCoverageSha256() != residual
                    || original.getSdkResidualFragment().getVisibleRows() < 0
                    || original.getSdkResidualFragment().getVisibleRows() >= original.getExpectedRows()
                    || original.getExpectedRows() - original.getSdkResidualFragment().getVisibleRows()
                            != result.getIndexedRows()
                    || !result.getSdkJoined() || result.getCompleteCoverage() == residual
                    || !original.getExactReceipts().getObjectsList().equals(result.getOriginalDataMembersList())
                    || !request.getIndexMembersList().equals(result.getIndexMembersList())) {
                throw new IllegalArgumentException("Scalar observation differs from the exact accepted publication");
            }
            if (original.getSdkFragmentsCount() > 0) {
                var indexMembers = result.getIndexMembersList().stream()
                        .map(member -> new IndexMember(member.getRelativePath(),
                                member.getRevision().getSizeBytes(), requireDigest(member.getContentSha256())))
                        .toList();
                var joined = LanceSdkScalarIndexRosterWire.requireJoined(original,
                        request.getSdkSegmentsList(), indexMembers);
                if (!result.getSdkRosterSha256().equals(checksum(joined.sha256()))) {
                    throw new IllegalArgumentException("Accepted scalar observation lost its exact SDK roster");
                }
                var ids = joined.segments().stream().map(LanceSdkScalarIndexRoster.Segment::sdkId)
                        .sorted(Comparator.comparing(UUID::toString)).toList();
                if (!residual) {
                    return acceptedCoverageResult(accepted, ids, ByteString.EMPTY, result);
                }
                var expected = LanceSdkScalarIndexRosterWire.residualCoverageSha256(
                        original, accepted.manifestSha256(), ids);
                if (!result.getResidualCoverageSha256().equals(checksum(expected))) {
                    throw new IllegalArgumentException("Scalar publication lost independent residual coverage");
                }
                return acceptedCoverageResult(accepted, ids, ByteString.copyFrom(expected), result);
            }
            if (residual || request.getSdkSegmentsCount() != 0 || result.hasSdkRosterSha256()) {
                throw new IllegalArgumentException("Legacy scalar observation unexpectedly contains an SDK roster");
            }
            var ids = new ArrayList<UUID>();
            ids.add(canonicalSegmentId(original.getIndexUuid()));
            if (!original.getSecondSegmentUuid().isEmpty()) {
                ids.add(canonicalSegmentId(original.getSecondSegmentUuid()));
            }
            if (ids.stream().distinct().count() != ids.size()
                    || ids.contains(canonicalSegmentId(original.getTransactionUuid()))) {
                throw new IllegalArgumentException("Scalar publication contains conflicting segment identities");
            }
            var members = new java.util.HashSet<UUID>();
            for (var member : result.getIndexMembersList()) {
                var path = member.getRelativePath();
                var id = ids.stream().filter(segment -> path.startsWith("_indices/" + segment + "/"))
                        .findFirst().orElseThrow(() ->
                                new IllegalArgumentException("Observed index member is outside the original roster"));
                members.add(id);
            }
            if (members.size() != ids.size()) {
                throw new IllegalArgumentException("Accepted scalar publication has incomplete segment evidence");
            }
            var ordered = ids.stream().sorted(Comparator.comparing(UUID::toString)).toList();
            return acceptedCoverageResult(accepted, ordered, ByteString.EMPTY, result);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored accepted scalar observation is malformed", malformed);
        }
    }

    private static UUID canonicalSegmentId(String value) {
        var id = UUID.fromString(value);
        if (!id.toString().equals(value) || (id.getMostSignificantBits() == 0 && id.getLeastSignificantBits() == 0)) {
            throw new IllegalArgumentException("Original index identity is not a canonical nonzero UUID");
        }
        return id;
    }

    private static byte[] sha(byte[] bytes) { return Sha256Digests.sha256().digest(bytes); }

    private static Checksum checksum(byte[] bytes) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(bytes)).build();
    }

    private static Checksum checksum(String hex) { return checksum(HexFormat.of().parseHex(hex)); }

    private static String requireDigest(Checksum value) {
        if (value.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256 || value.getDigest().size() != 32
                || !value.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Original index requires an exact content SHA-256");
        }
        return HexFormat.of().formatHex(value.getDigest().toByteArray());
    }
}
