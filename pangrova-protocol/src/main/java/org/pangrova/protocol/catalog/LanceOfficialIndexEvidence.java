package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOfficialIndexCandidate.IndexMember;
import org.pangrova.protocol.catalog.LanceOfficialIndexCandidate.Output;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceOfficialIndexMemberFact;
import org.pangrova.protocol.v2.LanceOfficialIndexMemberPutRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexMemberPutResult;
import org.pangrova.protocol.v2.LanceOfficialIndexObserveRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexObserveResult;
import org.pangrova.protocol.v2.LanceOfficialIndexPrepareRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexPrepareResult;
import org.pangrova.protocol.v2.LanceOfficialIndexRetireRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexRetireResult;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.nio.ByteBuffer;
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
public final class LanceOfficialIndexEvidence {
    private LanceOfficialIndexEvidence() {}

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
        private final LanceOfficialIndexProposal proposal;
        private final LanceOfficialIndexPrepareRequest wire;

        private Request(LanceOfficialIndexProposal proposal, LanceOfficialIndexPrepareRequest wire) {
            this.proposal = proposal;
            this.wire = wire;
        }

        public LanceOfficialIndexProposal proposal() { return proposal; }
        public SourcePublicationReservation reservation() { return proposal.reservation(); }
        public Lease lease() {
            return Lease.from(wire.getExecutionOwner(), wire.getControlEpoch(), wire.getDeadlineEpochMs());
        }
        public Worker worker() { return Worker.from(wire.getTargetWorkerId(), wire.getTargetWorker()); }
        public long timestampNanos() { return wire.getTimestampEpochNanos(); }
        public byte[] bytes() { return wire.toByteArray(); }
        public byte[] digest() { return sha(bytes()); }
        public LanceOfficialIndexPrepareRequest wire() { return wire; }
    }

    /** Build only from the original accepted data proposal and selected existing Worker. */
    public static Request request(LanceOfficialIndexProposal proposal, CatalogExecutionBinding catalog,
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
        proposal.sourceMembers().forEach(data -> receipts.addObjects(
                NativeDatasetReadReceiptCodec.encodeObject(root, data)));
        var wire = LanceOfficialIndexPrepareRequest.newBuilder().setCatalog(catalog).setSecurity(security)
                .setExecutionId(proposal.executionId()).setExecutionOwner(lease.wire())
                .setControlEpoch(lease.controlEpoch())
                .setDeadlineEpochMs(lease.deadlineMs()).setAcceptedSource(SourceSnapshotCodec.encode(
                        proposal.source().reference(), catalog))
                .setExactReceipts(receipts).setProposalFingerprint(proposal.fingerprint())
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setTimestampEpochNanos(timestamp).setStableFieldId(proposal.fieldId())
                .setFieldName(proposal.fieldName())
                .setIndexName(proposal.indexName()).setSpec(proposal.spec())
                .setSourceReadBudgetBytes(proposal.budget().sourceReadBytes())
                .setIndexWriteBudgetBytes(proposal.budget().indexBytes())
                .setMaximumIndexMembers(proposal.budget().indexMembers())
                .setMetadataBudgetBytes(proposal.budget().metadataBytes())
                .setTargetWorkerId(worker.id()).setTargetWorker(worker.wire()).setExpectedRows(proposal.target().rows())
                .build();
        return new Request(proposal, wire);
    }

    /** Reopen the exact canonical bytes retained before original SDK dispatch. */
    public static Request reopenRequest(LanceOfficialIndexProposal proposal, byte[] bytes) {
        try {
            var actual = LanceOfficialIndexPrepareRequest.parseFrom(bytes);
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

    private static void requireCatalog(LanceOfficialIndexProposal proposal, CatalogExecutionBinding catalog,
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
        private final LanceOfficialIndexPrepareResult wire;
        private final LanceOfficialIndexCandidate candidate;

        private Prepared(Request request, LanceOfficialIndexPrepareResult wire, LanceOfficialIndexCandidate candidate) {
            this.request = request;
            this.wire = wire;
            this.candidate = candidate;
        }

        public Request request() { return request; }
        public LanceOfficialIndexCandidate candidate() { return candidate; }
        public LanceOfficialIndexPrepareResult wire() { return wire; }
        public byte[] bytes() { return wire.toByteArray(); }
        public byte[] digest() { return sha(bytes()); }
    }

    /** The original actual joined SDK output, never an already accepted snapshot. */
    public static Prepared prepared(Request request, LanceOfficialIndexPrepareResult actual) {
        var proposal = request.proposal();
        var members = actual.getIndexMembersList().stream()
                .map(member -> new IndexMember(member.getRelativePath(), member.getSizeBytes(),
                        requireDigest(member.getContentSha256()))).toList();
        var candidate = new LanceOfficialIndexCandidate(proposal, UUID.fromString(actual.getIndexUuid()),
                UUID.fromString(actual.getTransactionUuid()), actual.getStableFieldId(), actual.getIndexedRows(),
                actual.getManifestBytes(), actual.getTransactionBytes(),
                requireDigest(actual.getIndexDetailsSha256()), members);
        var expected = LanceOfficialIndexPrepareResult.newBuilder().setProposalFingerprint(proposal.fingerprint())
                .setPrepareRequestSha256(checksum(request.digest()))
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setStableFieldId(proposal.fieldId()).setIndexedRows(proposal.target().rows())
                .setManifestBytes(candidate.manifest())
                .setManifestSha256(ProtocolChecksums.sha256(candidate.manifest()))
                .setTransactionBytes(candidate.transaction())
                .setTransactionSha256(ProtocolChecksums.sha256(candidate.transaction())).setSdkJoined(true)
                .setSpec(proposal.spec()).setIndexDetailsSha256(checksum(candidate.indexDetailsSha256()));
        candidate.indexMembers().forEach(member -> expected.addIndexMembers(member(member)));
        if (!actual.equals(expected.build())) {
            throw new IllegalArgumentException("Original index SDK output differs from its immutable proposal");
        }
        return new Prepared(request, actual, candidate);
    }

    /** Reopen the actual original SDK result without issuing another build. */
    public static Prepared reopenPrepared(Request request, byte[] bytes) {
        try {
            var response = prepared(request, LanceOfficialIndexPrepareResult.parseFrom(bytes));
            if (!java.util.Arrays.equals(bytes, response.bytes())) {
                throw new IllegalArgumentException("Stored index SDK result is not its original canonical bytes");
            }
            return response;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored original index result is malformed", malformed);
        }
    }

    private static LanceOfficialIndexMemberFact member(IndexMember fact) {
        return LanceOfficialIndexMemberFact.newBuilder().setRelativePath(fact.relativePath()).setSizeBytes(fact.bytes())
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
                case MANIFEST -> manifest = receipt;
                case TRANSACTION -> transaction = receipt;
                default -> throw new IllegalStateException("Unknown original index output role");
            }
        }
        return new Verified(manifest, transaction, index);
    }

    /** Exact request for the original Worker to transfer or reopen its one actual closed SDK member. */
    public static LanceOfficialIndexMemberPutRequest memberPut(Prepared prepared, UUID reservation, int ordinal,
            Lease lease, Optional<ExactObjectRevision> acknowledged) {
        var members = prepared.candidate().indexMembers();
        if (ordinal < 0 || ordinal >= members.size()) {
            throw new IllegalArgumentException("Original index member ordinal is outside its closure");
        }
        var body = LanceOfficialIndexMemberPutRequest.newBuilder().setOriginal(prepared.request().wire())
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
    public static MemberAcknowledgement requireMemberPut(Prepared prepared, LanceOfficialIndexMemberPutRequest request,
            LanceOfficialIndexMemberPutResult actual) {
        var acknowledged = request.hasAcknowledgedRevision()
                ? Optional.of(ObjectRevisionCodec.decode(request.getAcknowledgedRevision()))
                : Optional.<ExactObjectRevision>empty();
        var expected = memberPut(prepared, UUID.fromString(request.getReservationId()), request.getOrdinal(),
                Lease.from(request.getExecutionOwner(), request.getControlEpoch(), request.getDeadlineEpochMs()),
                acknowledged);
        if (!expected.equals(request) || !Sha256Digests.equalSha256(actual.getProposalFingerprint(),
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
        private final LanceOfficialIndexObserveRequest wire;

        private Observe(Prepared prepared, Verified verified, LanceOfficialIndexObserveRequest wire) {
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
        public LanceOfficialIndexObserveRequest wire() { return wire; }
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
        for (var data : proposal.sourceMembers()) required = Math.addExact(required, data.revision().sizeBytes());
        for (var output : outputs) required = Math.addExact(required, output.revision().sizeBytes());
        var grant = proposal.budget();
        long maximum = Math.addExact(Math.addExact(grant.sourceReadBytes(), grant.indexBytes()),
                grant.metadataBytes());
        if (objectReadBudget < required || objectReadBudget > maximum) {
            throw new IllegalArgumentException(
                    "Independent index observation requires its explicit original read budget");
        }
        var root = proposal.source().table().datasetUri();
        var wire = LanceOfficialIndexObserveRequest.newBuilder().setOriginal(prepared.request().wire())
                .setPrepareResponseSha256(checksum(prepared.digest()))
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(root, canonical.manifest()))
                .setTransaction(NativeDatasetReadReceiptCodec.encodeObject(root, canonical.transaction()))
                .setExecutionOwner(lease.wire()).setControlEpoch(lease.controlEpoch())
                .setDeadlineEpochMs(lease.deadlineMs())
                .setObserverWorkerId(observer.id()).setObserverWorker(observer.wire())
                .setObjectReadBudgetBytes(objectReadBudget);
        canonical.indexMembers().forEach(receipt ->
                wire.addIndexMembers(NativeDatasetReadReceiptCodec.encodeObject(root, receipt)));
        return new Observe(prepared, canonical, wire.build());
    }

    /** Restore the original exact observation request without inventing another observer or deadline. */
    public static Observe reopenObserve(Prepared prepared, Verified verified, byte[] bytes) {
        try {
            var actual = LanceOfficialIndexObserveRequest.parseFrom(bytes);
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
            LanceOfficialIndexObserveResult wire) {
        public Observed {
            members = List.copyOf(members);
        }

        public byte[] bytes() { return wire.toByteArray(); }
        public byte[] digest() { return sha(bytes()); }
    }

    /**
     * Check one retained contributor against its independently observed CREATE evidence.
     * The caller must supply the index members selected by an independent readback of
     * the current manifest, not this historical observation's object list. This check
     * confers no read, retention or publication authority.
     */
    public static List<ExactReceipt> requireOriginalVersionedMembers(Observed original,
            List<ExactReceipt> currentMembers) {
        var verified = observed(original.original(), original.wire()).original().verified();
        var expectedMembers = verified.indexMembers();
        if (currentMembers.size() != expectedMembers.size()) {
            throw new IllegalArgumentException("Retained official index lacks its exact original object members");
        }
        var ordered = currentMembers.stream().sorted(Comparator.comparing(ExactReceipt::uri)).toList();
        if (!ordered.equals(expectedMembers.stream().sorted(Comparator.comparing(ExactReceipt::uri)).toList())) {
            throw new IllegalArgumentException("Retained official index differs from its original object revisions");
        }
        return ordered;
    }

    /** Reopen only the directly accepted, independently observed official CREATE publication. */
    public static List<ExactReceipt> acceptedOriginalMembers(AcceptedSourceSnapshot accepted, int fieldId,
            String field, byte[] requestBytes, byte[] responseBytes) {
        if (requestBytes == null || responseBytes == null
                || requestBytes.length > LanceOfficialIndexCommandProof.MAX_BODY_BYTES
                || responseBytes.length > LanceOfficialIndexCommandProof.MAX_BODY_BYTES) {
            throw new IllegalArgumentException("Official index lacks its original bounded observation");
        }
        try {
            var request = LanceOfficialIndexObserveRequest.parseFrom(requestBytes);
            var result = LanceOfficialIndexObserveResult.parseFrom(responseBytes);
            var original = request.getOriginal();
            var base = SourceSnapshotCodec.decode(original.getAcceptedSource(), original.getCatalog());
            var manifest = request.getManifest();
            if (!java.util.Arrays.equals(requestBytes, request.toByteArray())
                    || !java.util.Arrays.equals(responseBytes, result.toByteArray())
                    || !base.deployment().catalog().equals(accepted.deployment().catalog())
                    || !base.deployment().incarnation().equals(accepted.deployment().incarnation())
                    || base.deployment().revision() != accepted.acceptedOriginRevision()
                    || !base.tenant().equals(accepted.tenant()) || !base.tableId().equals(accepted.tableId())
                    || base.generation() != accepted.generation() || !base.datasetUri().equals(accepted.datasetUri())
                    || !base.exactRevisionScopeSha256().equals(accepted.exactRevisionScopeSha256())
                    || !java.security.MessageDigest.isEqual(base.schemaSha256(), accepted.schemaSha256())
                    || base.version() != accepted.version() - 1
                    || !original.getProposalFingerprint().equals(accepted.membershipId())
                    || !result.getProposalFingerprint().equals(accepted.membershipId())
                    || !manifest.getRelativePath().equals(accepted.manifestRelativePath())
                    || manifest.getRevision().getSizeBytes() != accepted.manifestSize()
                    || !manifest.getContentSha256().equals(checksum(accepted.manifestSha256()))
                    || !result.getManifestSha256().equals(manifest.getContentSha256())
                    || !result.getTransactionSha256().equals(request.getTransaction().getContentSha256())
                    || !result.getObserveRequestSha256().equals(checksum(sha(requestBytes)))
                    || !result.getPrepareResponseSha256().equals(request.getPrepareResponseSha256())
                    || !result.getIndexUuid().equals(original.getIndexUuid())
                    || !result.getTransactionUuid().equals(original.getTransactionUuid())
                    || original.getStableFieldId() != fieldId || result.getStableFieldId() != fieldId
                    || !original.getFieldName().equals(field) || !result.getFieldName().equals(field)
                    || !original.getIndexName().equals(result.getIndexName())
                    || !original.getSpec().equals(result.getSpec()) || !result.getSdkJoined()
                    || !result.getCompleteCoverage() || result.getIndexedRows() <= 0
                    || result.getIndexedRows() != original.getExpectedRows()
                    || !result.getIndexMembersList().equals(request.getIndexMembersList())
                    || result.getIndexMembersCount() == 0
                    || result.getIndexMembersCount() > LanceOfficialIndexProposal.MAX_MEMBERS) {
                throw new IllegalArgumentException("Official index observation does not own this publication");
            }
            LanceOfficialIndexProposal.requireSpec(result.getSpec());
            requireDigest(result.getIndexDetailsSha256());
            String prefix = "_indices/" + UUID.fromString(result.getIndexUuid()) + "/";
            var scope = new CatalogObjectMembership.Scope(accepted.exactRevisionScopeSha256(), accepted.datasetUri());
            var members = new ArrayList<ExactReceipt>();
            long bytes = 0;
            for (var receipt : result.getIndexMembersList()) {
                if (!receipt.getRelativePath().startsWith(prefix)) {
                    throw new IllegalArgumentException("Official index member belongs to a different segment");
                }
                var exact = NativeDatasetReadReceiptCodec.decodeObject(accepted.datasetUri(), receipt);
                var known = exact.toMembershipReceipt(scope);
                bytes = Math.addExact(known.bytes(), bytes);
                if (known.bytes() <= 0 || bytes > LanceOfficialIndexProposal.MAX_INDEX_BYTES) {
                    throw new IllegalArgumentException("Official index member exceeds its immutable byte grant");
                }
                members.add(exact);
            }
            members.sort(Comparator.comparing(ExactReceipt::uri));
            if (members.stream().map(ExactReceipt::uri).distinct().count() != members.size()) {
                throw new IllegalArgumentException("Official index repeats an immutable member");
            }
            return List.copyOf(members);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored original official index observation is malformed", malformed);
        }
    }

    /** Prove a retained segment using this CREATE's independently joined complete closure. */
    public static void requireAcceptedRetainedMembers(AcceptedSourceSnapshot current,
            AcceptedSourceSnapshot parent, AcceptedSourceClosure closure, int currentFieldId,
            String currentField, byte[] requestBytes, byte[] responseBytes, List<ExactReceipt> originals) {
        acceptedOriginalMembers(current, currentFieldId, currentField, requestBytes, responseBytes);
        try {
            var request = LanceOfficialIndexObserveRequest.parseFrom(requestBytes);
            var observed = LanceOfficialIndexObserveResult.parseFrom(responseBytes);
            var original = request.getOriginal();
            var base = SourceSnapshotCodec.decode(original.getAcceptedSource(), original.getCatalog());
            if (originals.isEmpty() || !SourceRetentionIdentity.from(base)
                    .equals(SourceRetentionIdentity.from(parent))
                    || !closure.publication().equals(
                            SourceRetentionIdentity.from(current))
                    || !observed.getCompleteMembershipSha256().equals(checksum(closure.dataMembershipSha256()))) {
                throw new IllegalArgumentException("Official index retention differs from its original CAS lineage");
            }
            var retained = original.getExactReceipts().getObjectsList().stream()
                    .filter(member -> member.getRelativePath().startsWith("_indices/"))
                    .map(member -> NativeDatasetReadReceiptCodec.decodeObject(current.datasetUri(), member)).toList();
            if (!retained.equals(originals)) {
                throw new IllegalArgumentException(
                        "Official CREATE did not independently retain these INDEX revisions");
            }
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored retained official index lineage is malformed", malformed);
        }
    }

    /** Compare the actual independently joined SDK observation, not a synthetic/caller-reported visibility ACK. */
    public static Observed observed(Observe original, LanceOfficialIndexObserveResult actual) {
        var proposal = original.prepared().request().proposal();
        var root = proposal.source().table().datasetUri();
        var verified = original.verified();
        var members = new ArrayList<>(proposal.sourceMembers());
        members.addAll(verified.indexMembers());
        members.sort(Comparator.comparing(ExactReceipt::uri));
        var scope = new CatalogObjectMembership.Scope(proposal.source().reference().exactRevisionScopeSha256(), root);
        var required = members.stream().map(receipt -> new CatalogObjectMembership.Required(
                receipt.uri(), receipt.revision().sizeBytes())).iterator();
        var membership = CatalogObjectMembership.verifyExact(scope, required, members.iterator()).digest(scope);
        var expected = LanceOfficialIndexObserveResult.newBuilder().setProposalFingerprint(proposal.fingerprint())
                .setObserveRequestSha256(checksum(original.digest()))
                .setPrepareResponseSha256(checksum(original.prepared().digest()))
                .setIndexUuid(proposal.indexId().toString()).setTransactionUuid(proposal.transactionId().toString())
                .setStableFieldId(proposal.fieldId()).setFieldName(proposal.fieldName())
                .setIndexName(proposal.indexName())
                .setSpec(proposal.spec()).setIndexedRows(proposal.target().rows())
                .setCompleteCoverage(true).setManifestSha256(checksum(verified.manifest().sha256()))
                .setTransactionSha256(checksum(verified.transaction().sha256()))
                .setCompleteMembershipSha256(checksum(membership)).setSdkJoined(true)
                .setIndexDetailsSha256(checksum(original.prepared().candidate().indexDetailsSha256()));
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
    public static LanceOfficialIndexRetireRequest retire(Observed observed, Lease current) {
        var canonical = reopenObserved(observed.original(), observed.bytes());
        return LanceOfficialIndexRetireRequest.newBuilder().setObservation(canonical.original().wire())
                .setObserved(canonical.wire()).setObservationResponseSha256(checksum(canonical.digest()))
                .setExecutionOwner(current.wire()).setControlEpoch(current.controlEpoch())
                .setDeadlineEpochMs(current.deadlineMs()).build();
    }

    /** Require the actual same-stage retirement acknowledgement, not an inferred provider deletion. */
    public static void requireRetired(Observed observed, LanceOfficialIndexRetireResult actual) {
        var original = observed.original();
        var expected = LanceOfficialIndexRetireResult.newBuilder()
                .setProposalFingerprint(original.prepared().request().proposal().fingerprint())
                .setPrepareResponseSha256(checksum(original.prepared().digest()))
                .setObservationResponseSha256(checksum(observed.digest())).setSdkRetired(true).build();
        if (!actual.equals(expected)) {
            throw new IllegalStateException("Original local official index stage retirement is unconfirmed");
        }
    }

    /** Reopen only the exact independently joined canonical bytes retained by the original owner. */
    public static Observed reopenObserved(Observe original, byte[] bytes) {
        try {
            var value = observed(original, LanceOfficialIndexObserveResult.parseFrom(bytes));
            if (!java.util.Arrays.equals(bytes, value.bytes())) {
                throw new IllegalArgumentException("Stored index observation response is not its canonical bytes");
            }
            return value;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored original index observation response is malformed", malformed);
        }
    }

    /**
     * Canonical identity of the official Any's actual type URL and immutable value bytes.
     * This deliberately does not interpret the SDK message or grant publication authority.
     * The actual official builder and independent observer must supply the same digest.
     */
    public static String detailsSha256(String typeUrl, ByteString value) {
        Objects.requireNonNull(typeUrl);
        Objects.requireNonNull(value);
        if (typeUrl.isBlank()) {
            throw new IllegalArgumentException("Official index details must have an actual type");
        }
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova-lance-official-index-details-v1");
        Sha256Digests.updateUtf8Frame(digest, typeUrl);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.size()).array());
        value.asReadOnlyByteBufferList().forEach(digest::update);
        return HexFormat.of().formatHex(digest.digest());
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
