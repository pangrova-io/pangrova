package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveRequest;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobCandidateSelection;
import org.pangrova.protocol.v2.LanceBlobRowSegmentSeal;
import org.pangrova.protocol.v2.LanceBlobRowTreeSeal;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageMemberRequest;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Bounded original retired candidate observation. It creates no accepted snapshot or write grant. */
public final class LanceBlobCandidateCodec {
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;
    public static final long MAX_STAGE_BYTES = 256L * 1024 * 1024;
    public static final long DECODED_BYTES = 16L * 1024 * 1024;

    private static final int MAX_OBSERVATION_BYTES = 1024;
    private static final int MAX_ROWS = 4096;
    private static final int SEGMENT_ROWS = 256;
    private static final int SEGMENT_FORMAT_VERSION = 2;
    private static final int MAX_DATA_MEMBERS = 256;

    private LanceBlobCandidateCodec() {}

    /** Validate an issued original observer; legacy observations remain readable as historical evidence. */
    public static void requireRequest(LanceBlobCandidateObserveRequest request) {
        requireBaseRequest(request);
        if (request.hasOriginalObserver()) {
            var observer = request.getOriginalObserver();
            var original = new OriginalObserverCall(request.toBuilder().setOriginalObserver(
                    observer.toBuilder().clearInvocationId().clearRequestSha256()).build());
            if (!observer.getInvocationId().matches("[0-9a-f]{32}")
                    || observer.getRequestSha256().size() != 32
                    || !java.security.MessageDigest.isEqual(original.sha256(),
                            observer.getRequestSha256().toByteArray())) {
                throw new IllegalArgumentException("Blob observation differs from its exact original issuance");
            }
        }
    }

    /** Original immutable observer request before the existing journal issues its one invocation ID. */
    public static final class OriginalObserverCall {
        private final byte[] canonical;

        private OriginalObserverCall(LanceBlobCandidateObserveRequest request) {
            requireBaseRequest(request);
            if (!request.getUnknownFields().asMap().isEmpty() || !request.hasOriginalObserver()
                    || !request.getOriginalObserver().hasTargetWorker()
                    || !request.getOriginalObserver().getInvocationId().isEmpty()
                    || !request.getOriginalObserver().getRequestSha256().isEmpty()
                    || !request.getOriginalObserver().getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Blob observer requires its actual original Worker target");
            }
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.from(
                    request.getOriginalObserver().getTargetWorker());
            canonical = request.toByteArray();
        }

        private LanceBlobCandidateObserveRequest request() {
            try {
                return LanceBlobCandidateObserveRequest.parseFrom(canonical);
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Stored original Blob observer request is malformed", malformed);
            }
        }

        public byte[] sha256() {
            return org.pangrova.common.crypto.Sha256Digests.sha256().digest(canonical);
        }

        /** Match the original durable candidate, producer and exact source selection. */
        public boolean matches(org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
                LanceBlobStageAuthority.StageGrant producer, OriginalSelection selection) {
            var request = request();
            var stage = request.getStage();
            var original = producer.invocation();
            return original.executionId().equals(stage.getExecutionId())
                    && reservation.executionId().equals(stage.getExecutionId())
                    && original.invocationId().equals(stage.getInvocationId())
                    && java.security.MessageDigest.isEqual(original.requestSha256(),
                            stage.getRequestSha256().toByteArray())
                    && java.security.MessageDigest.isEqual(HexFormat.of().parseHex(reservation.fingerprint()),
                            stage.getPublicationIntentSha256().toByteArray())
                    && reservation.base().datasetUri().equals(stage.getDatasetUri())
                    && java.security.MessageDigest.isEqual(
                            HexFormat.of().parseHex(reservation.exactRevisionScopeSha256()),
                            stage.getExactRevisionScopeSha256().toByteArray())
                    && selection.wireSelection().equals(request.getSelection())
                    && matchesCreation(reservation, stage, selection.wireSelection());
        }

        private static boolean matchesCreation(
                org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
                LanceBlobStageControlRequest stage, LanceBlobCandidateSelection selection) {
            if (selection.getClosureProfileValue() != 2) return !selection.hasCreateReservation();
            if (reservation.base().version() != 0) return !selection.hasCreateReservation();
            var genesis = LanceBlobExtentProfile.genesis(reservation, stage.getCatalog());
            return selection.hasCreateReservation()
                    && selection.getCreateReservation().equals(genesis.reservation())
                    && selection.getInventory().getPhysicalSchemaSha256().equals(genesis.physicalSchema());
        }

        /** Confirm the original execution owner, principal and catalog deployment. */
        public boolean ownedBy(String owner, String incarnation, long token, String tenant, String principal,
                org.pangrova.connector.api.metadata.SourceCatalogDeployment deployment) {
            var request = request();
            var stage = request.getStage();
            return stage.getExecutionOwner().getOwnerId().equals(owner)
                    && stage.getExecutionOwner().getOwnerIncarnation().equals(incarnation)
                    && stage.getExecutionOwner().getFencingToken() == token
                    && stage.getSecurity().getTenantId().equals(tenant)
                    && stage.getSecurity().getPrincipal().equals(principal)
                    && stage.getCatalog().getCatalogName().equals(deployment.catalog())
                    && stage.getCatalog().getCatalogIncarnationId().equals(deployment.incarnation())
                    && stage.getCatalog().getCatalogRevision() == deployment.revision();
        }

        /** Bind the journal-issued identifier to the immutable original request. */
        public LanceBlobCandidateObserveRequest issue(
                org.pangrova.connector.api.metadata.SourcePrepareInvocation invocation) {
            var request = request();
            if (!invocation.executionId().equals(request.getStage().getExecutionId())
                    || !java.security.MessageDigest.isEqual(HexFormat.of().parseHex(invocation.fingerprint()),
                            request.getStage().getPublicationIntentSha256().toByteArray())
                    || !java.security.MessageDigest.isEqual(invocation.requestSha256(), sha256())) {
                throw new IllegalArgumentException("Blob observer differs from its original journal issuance");
            }
            return request.toBuilder().setOriginalObserver(request.getOriginalObserver().toBuilder()
                    .setInvocationId(invocation.invocationId())
                    .setRequestSha256(ByteString.copyFrom(invocation.requestSha256()))).build();
        }
    }

    /** Designated independent Worker identity is captured from its actual existing registration. */
    public static OriginalObserverCall observerCall(LanceBlobCandidateObserveRequest request,
            org.pangrova.protocol.v2.WorkerExecutionIdentity target) {
        return new OriginalObserverCall(request.toBuilder().setOriginalObserver(
                org.pangrova.protocol.v2.LanceBlobObserverInvocation.newBuilder().setTargetWorker(target)).build());
    }

    /** Reopen an immutable independently joined observer result against its original journal identity. */
    public static void requireStoredObserver(org.pangrova.connector.api.metadata.SourcePrepareInvocation invocation,
            LanceBlobCandidateObserveResult result) {
        if (!result.hasOriginalObserver() || !result.getOriginalObserver().hasTargetWorker()
                || !invocation.invocationId().equals(result.getOriginalObserver().getInvocationId())
                || !java.security.MessageDigest.isEqual(invocation.requestSha256(),
                        result.getOriginalObserver().getRequestSha256().toByteArray())) {
            throw new IllegalArgumentException("Blob observation differs from its original independent receipt");
        }
        org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.from(
                result.getOriginalObserver().getTargetWorker());
    }

    /** Validate one original qualified candidate and exact member receipts. */
    private static void requireBaseRequest(LanceBlobCandidateObserveRequest request) {
        var stage = request.getStage();
        var selection = request.getSelection();
        if (selection.getClosureProfileValue() == 2) {
            // The independent observer's actual canonical request retains the
            // exact witness; only check the base stage envelope separately.
            // Standalone stage OBSERVE never carries this witness.
            LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE,
                    stage.toBuilder().clearExtentSuccessorWitness().build());
            requireExtentRequest(request);
            return;
        }
        if (stage.getClosureProfileValue() != 0) {
            throw new IllegalArgumentException("Original typed observer cannot fall back to a legacy candidate");
        }
        LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE,
                stage);
        LanceBlobExtentProfile.requireLegacyCandidate(selection);
        if (!request.hasSelection() || !selection.hasInventory() || !selection.hasManifest()
                || !selection.hasTransaction() || selection.getRetirementResponseSha256().size() != 32
                || selection.getMetadataBudgetBytes() < 64 * 1024
                || selection.getMetadataBudgetBytes() > MAX_METADATA_BYTES
                || selection.getInventory().getMembersCount() != selection.getDataAndMediaCount() + 2
                        + (selection.hasSegmentManifest() ? 1 : 0)
                || selection.getDataAndMediaCount() == 0 || selection.getDataAndMediaCount() > MAX_DATA_MEMBERS) {
            throw new IllegalArgumentException("Invalid bounded original retired Blob candidate");
        }
        var parent = selection.hasAppendBase()
                ? Optional.of(LanceBlobAppendParent.decode(selection.getAppendBase(), stage.getCatalog(),
                        stage.getDatasetUri(), HexFormat.of().formatHex(stage.getExactRevisionScopeSha256()
                                .toByteArray())))
                : Optional.<LanceBlobAppendParent>empty();
        requireInventory(selection.getInventory(), stage.getPublicationIntentSha256(), parent);
        if (parent.isPresent()) {
            var prior = parent.orElseThrow();
            if (prior.wire().hasSegmentManifest() && !selection.hasSegmentManifest()) {
                throw new IllegalArgumentException("Blob APPEND cannot omit its original retained segment manifest");
            }
            if (!prior.snapshot().tenant().equals(stage.getSecurity().getTenantId())
                    || prior.members().size() + selection.getDataAndMediaCount() > MAX_DATA_MEMBERS
                    || selection.getDataAndMediaList().stream()
                            .mapToLong(member -> member.getRevision().getSizeBytes())
                            .reduce(prior.memberBytes(), Math::addExact) > MAX_STAGE_BYTES) {
                throw new IllegalArgumentException("Blob APPEND candidate exceeds its original accepted cohort");
            }
            var oldPaths = prior.members().stream().map(CatalogObjectMembership.ExactReceipt::uri)
                    .collect(java.util.stream.Collectors.toSet());
            if (selection.getDataAndMediaList().stream().anyMatch(member ->
                    oldPaths.contains(stage.getDatasetUri() + "/" + member.getRelativePath()))) {
                throw new IllegalArgumentException("Blob APPEND cannot replace an original accepted object");
            }
        }
        if (selection.hasRetainedFile()) {
            var file = OriginalRetainedFile.require(selection.getRetainedFile(), stage.getExecutionId(),
                    stage.getSecurity().getTenantId());
            var old = parent.orElseThrow();
            if (selection.hasRetainedMedia() || !stage.getDatasetUri().startsWith("s3://")
                    || old.snapshot().tableId().equals(file.snapshot().tableId())
                    || old.snapshot().datasetUri().equals(file.snapshot().datasetUri())
                    || selection.getInventory().getRows() != old.rows() + 1) {
                throw new IllegalArgumentException("Retained FILE candidate differs from the original APPEND");
            }
        }
        if (selection.hasRetainedMedia()) {
            var media = selection.getRetainedMedia();
            var old = parent.orElseThrow();
            if (!media.getExecutionId().equals(stage.getExecutionId())
                    || !media.getSelection().getAcceptedSnapshot().equals(old.wire().getSnapshot())
                    || media.getSelection().getFieldId() != old.wire().getBlobFieldId()
                    || media.getRangeLength() <= 0
                    || media.getRangeLength() > NativeLanceBlobCodec.MAX_RETAINED_INPUT_BYTES
                    || selection.getInventory().getRows() != old.rows() + 1) {
                throw new IllegalArgumentException("Blob candidate differs from its original retained-media row");
            }
            if (media.getExternalReference()) {
                NativeLanceBlobCodec.requireExternalCandidate(media, stage.getCatalog(), old);
                if (selection.getDataAndMediaList().stream().anyMatch(member ->
                        member.getRelativePath().startsWith("_blobs/"))) {
                    throw new IllegalArgumentException("External Blob candidate cannot include newly copied media");
                }
            }
            if (stage.getDatasetUri().startsWith("oss://")) {
                NativeLanceBlobCodec.requireQualifiedOssSelection(media.getSelection(), stage.getCatalog());
                NativeLanceBlobCodec.requirePlan(media.getSelection(), media.getOriginalPlan());
                if (!old.wire().getReceipts().getObjectsList().contains(media.getPayload())
                        || !old.wire().getReceipts().getObjectsList().containsAll(
                                media.getSelection().getDescriptorObjectsList())
                        || !old.wire().getReceipts().getManifest().equals(media.getSelection().getManifest())) {
                    throw new IllegalArgumentException(
                            "Original OSS observed held range differs from its exact parent");
                }
            }
            NativeDatasetReadReceiptCodec.digest(media.getRangeSha256());
        }
        requireMembers(request);
    }

    /** Independently reopen a genuine CREATE reservation or the exact retained APPEND parent. */
    private static void requireExtentRequest(LanceBlobCandidateObserveRequest request) {
        var stage = request.getStage();
        var selection = request.getSelection();
        var inventory = LanceBlobExtentStageSeal.storedInventory(selection.getInventory().toByteArray());
        if (stage.getClosureProfileValue() != 2 || selection.hasAppendBase() == selection.hasCreateReservation()
                || !selection.hasManifest() || !selection.hasTransaction() || !selection.hasExtentPack()
                || selection.hasSegmentManifest() || (selection.hasRetainedMedia() && selection.hasRetainedFile())
                || (selection.hasCreateReservation() && (selection.hasRetainedFile() || selection.hasRetainedMedia()))
                || !selection.getUnknownFields().asMap().isEmpty()
                || !inventory.hasProducerExtentRoot() || inventory.getBlobFieldIdsCount() != 1
                || inventory.getBlobFieldIds(0) < 0 || inventory.getRows() <= 0
                || inventory.getPhysicalSchemaSha256().size() != 32 || inventory.getSemanticSchemaSha256().size() != 32
                || selection.getRetirementResponseSha256().size() != 32
                || selection.getMetadataBudgetBytes() < 64 * 1024
                || selection.getMetadataBudgetBytes() > MAX_METADATA_BYTES
                || inventory.getMembersCount() != selection.getDataAndMediaCount() + 3
                || selection.getDataAndMediaCount() == 0 || selection.getDataAndMediaCount() > MAX_DATA_MEMBERS
                || inventory.getTransactionUuid().size() != 16 || inventory.getTimestampNanos() <= 0
                || !inventory.getPublicationIntentSha256().equals(stage.getPublicationIntentSha256())) {
            throw new IllegalArgumentException("Invalid bounded original extent candidate");
        }
        if ((selection.hasRetainedFile() || selection.hasRetainedMedia())
                && selection.getAppendBase().getClosureProfileValue() != 2) {
            throw new IllegalArgumentException("Retained input requires an already typed accepted APPEND parent");
        }
        var root = inventory.getProducerExtentRoot();
        LanceBlobExtentStageSeal.Origin origin;
        Optional<LanceBlobExtentProfile.ExtentAppendParent> parent;
        if (selection.hasCreateReservation()) {
            if (stage.hasExtentSuccessorWitness()) {
                throw new IllegalArgumentException("Original CREATE cannot carry an APPEND witness");
            }
            var genesis = LanceBlobExtentProfile.genesis(stage, selection.getCreateReservation(),
                    inventory.getPhysicalSchemaSha256());
            LanceBlobExtentProfile.requireGenesisRoot(root, genesis);
            origin = genesis;
            parent = Optional.empty();
        } else {
            var append = LanceBlobExtentProfile.requireExtentParent(selection.getAppendBase(), stage.getCatalog(),
                    stage.getDatasetUri(), HexFormat.of().formatHex(
                            stage.getExactRevisionScopeSha256().toByteArray()));
            LanceBlobStageControlCodec.requireExtentSuccessorWitness(stage, selection.getAppendBase(), append);
            var prior = append.prior();
            LanceBlobExtentProfile.requireSuccessorRoot(root, append.snapshot(),
                    HexFormat.of().formatHex(stage.getPublicationIntentSha256().toByteArray()));
            if (!append.snapshot().tenant().equals(stage.getSecurity().getTenantId())
                    || !append.permitsDelta(root.getRows() - prior.rows())
                    || root.getBlobFieldId() != prior.field()
                    || !inventory.getSemanticSchemaSha256().equals(prior.semanticSchema())
                    || !inventory.getPhysicalSchemaSha256().equals(
                            ByteString.copyFrom(append.snapshot().schemaSha256()))) {
                throw new IllegalArgumentException("Extent candidate differs from its exact original APPEND parent");
            }
            if (selection.hasRetainedFile()) {
                var file = OriginalRetainedFile.require(selection.getRetainedFile(), stage.getExecutionId(),
                        stage.getSecurity().getTenantId());
                if (!stage.getDatasetUri().startsWith("s3://")
                        || append.snapshot().tableId().equals(file.snapshot().tableId())
                        || append.snapshot().datasetUri().equals(file.snapshot().datasetUri())
                        || root.getRows() != prior.rows() + 1) {
                    throw new IllegalArgumentException(
                            "Retained FILE candidate differs from the original extent APPEND");
                }
            }
            if (selection.hasRetainedMedia()) {
                if (root.getRows() != prior.rows() + 1) {
                    throw new IllegalArgumentException("Typed retained media requires one original APPEND row");
                }
                NativeLanceBlobCodec.requireOriginalExtentMediaCandidate(selection.getRetainedMedia(),
                        stage.getCatalog(), stage.getExecutionId(), selection.getAppendBase());
                if (selection.getRetainedMedia().getExternalReference()
                        && selection.getDataAndMediaList().stream().anyMatch(member ->
                                member.getRelativePath().startsWith("_blobs/"))) {
                    throw new IllegalArgumentException("External extent candidate cannot include newly copied media");
                }
            }
            origin = prior;
            parent = Optional.of(append);
        }
        if (root.getRows() != inventory.getRows() || root.getBlobFieldId() != inventory.getBlobFieldIds(0)
                || root.getVersion() != inventory.getVersion()
                || !root.getParentPackSha256().equals(origin.packSha256())
                || !root.getRowRootSha256().equals(inventory.getProducerExtentRowRootSha256())
                || root.getDataObjects() != Math.addExact(origin.objects(), selection.getDataAndMediaCount())) {
            throw new IllegalArgumentException("Extent candidate differs from its exact original source");
        }
        LanceBlobExtentStageSeal.exactInitialPrefix(inventory);
        requireExtentMembers(request, origin, parent);
    }

    private static void requireExtentMembers(LanceBlobCandidateObserveRequest request,
            LanceBlobExtentStageSeal.Origin origin, Optional<LanceBlobExtentProfile.ExtentAppendParent> parent) {
        var selection = request.getSelection();
        var inventory = selection.getInventory();
        var data = selection.getDataAndMediaList().iterator();
        var oldTail = request.getStage().getExtentSuccessorWitness().getTailReceiptsList().stream()
                .map(LanceReadObjectReceipt::getRelativePath).collect(java.util.stream.Collectors.toSet());
        var prefix = org.pangrova.protocol.v2.LanceBlobExtentFinalizeInput.newBuilder()
                .setInitialInventorySha256(inventory.getOriginalInitialInventorySha256());
        long metadata = 0;
        long bytes = 0;
        int manifests = 0;
        int transactions = 0;
        int physicalData = 0;
        ByteString previous = ByteString.EMPTY;
        int terminal = inventory.getMembersCount() - 1;
        var transaction = inventory.getTransactionUuid().asReadOnlyByteBuffer();
        String manifestPath = "_pangrova/prepared/" + HexFormat.of().formatHex(
                request.getStage().getPublicationIntentSha256().toByteArray()) + ".manifest";
        String transactionPath = "_transactions/" + origin.version() + "-"
                + new UUID(transaction.getLong(), transaction.getLong()) + ".txn";
        for (int ordinal = 0; ordinal < inventory.getMembersCount(); ordinal++) {
            var member = inventory.getMembers(ordinal);
            if (ordinal < terminal
                    && ByteString.unsignedLexicographicalComparator().compare(
                            previous, member.getRelativePathBytes()) >= 0) {
                throw new IllegalArgumentException("Extent candidate changed original prefix order");
            }
            previous = member.getRelativePathBytes();
            LanceReadObjectReceipt receipt;
            switch (member.getRole()) {
                case MANIFEST -> {
                    receipt = selection.getManifest();
                    if (!member.getRelativePath().equals(manifestPath)) {
                        throw new IllegalArgumentException("Extent candidate manifest differs from original intent");
                    }
                    manifests++;
                }
                case TRANSACTION -> {
                    receipt = selection.getTransaction();
                    if (!member.getRelativePath().equals(transactionPath)) {
                        throw new IllegalArgumentException("Extent candidate transaction differs from original parent");
                    }
                    transactions++;
                }
                case DATA, MEDIA -> {
                    if (!data.hasNext() || !member.getRelativePath().startsWith(
                            member.getRole() == LanceBlobStageInventory.Member.Role.DATA ? "data/" : "_blobs/")) {
                        throw new IllegalArgumentException("Missing or invalid extent candidate receipt");
                    }
                    receipt = data.next();
                    bytes = Math.addExact(bytes, member.getSizeBytes());
                    if (member.getRole() == LanceBlobStageInventory.Member.Role.DATA) physicalData++;
                    if (oldTail.contains(member.getRelativePath()) || parent.map(value -> value.replacesLegacyMember(
                            request.getStage().getDatasetUri() + "/" + member.getRelativePath())).orElse(false)) {
                        throw new IllegalArgumentException("Extent candidate replaces original retained member");
                    }
                }
                case EXTENT_PACK -> {
                    receipt = selection.getExtentPack();
                    var root = inventory.getProducerExtentRoot();
                    if (ordinal != terminal || member.getSizeBytes() != root.getPackBytes()
                            || !member.getSha256().equals(root.getPackSha256())) {
                        throw new IllegalArgumentException("Extent pack differs from its terminal descriptor");
                    }
                }
                default -> throw new IllegalArgumentException("Unsupported extent candidate member");
            }
            requireReceipt(request, ordinal, receipt);
            if (ordinal < terminal) prefix.addVerifiedPrefix(receipt);
            if (member.getRole() != LanceBlobStageInventory.Member.Role.DATA
                    && member.getRole() != LanceBlobStageInventory.Member.Role.MEDIA) {
                metadata = Math.addExact(metadata, member.getSizeBytes());
            }
        }
        if (data.hasNext() || manifests != 1 || transactions != 1 || physicalData == 0
                || bytes <= 0 || bytes > MAX_STAGE_BYTES || metadata > selection.getMetadataBudgetBytes()
                || Math.addExact(metadata, bytes) != inventory.getTotalBytes()
                || Math.addExact(origin.bytes(), bytes) != inventory.getProducerExtentRoot().getDataBytes()
                || !LanceBlobExtentStageSeal.receiptDigest(prefix.build()).equals(
                        inventory.getVerifiedPrefixReceiptsSha256())) {
            throw new IllegalArgumentException("Incomplete original extent candidate receipt cohort");
        }
    }

    /** Construct the typed selection only from the exact original verified ordinal receipts. */
    public static OriginalSelection extentSelection(String datasetUri, LanceBlobStageInventory inventory,
            org.pangrova.protocol.v2.LanceBlobAppendBase parent, long metadataBudget, byte[] retirement,
            java.util.List<CatalogObjectMembership.ExactReceipt> receipts) {
        return extentSelection(datasetUri, inventory, parent, metadataBudget, retirement, receipts, Optional.empty());
    }

    /** Exact original separately held FILE, frozen with the APPEND candidate for the independent observer. */
    public static OriginalSelection extentSelection(String datasetUri, LanceBlobStageInventory inventory,
            org.pangrova.protocol.v2.LanceBlobAppendBase parent, long metadataBudget, byte[] retirement,
            java.util.List<CatalogObjectMembership.ExactReceipt> receipts,
            Optional<org.pangrova.protocol.v2.OriginalArrowRetainedFileInput> file) {
        return extentSelection(datasetUri, inventory, parent, metadataBudget, retirement, receipts,
                Optional.empty(), file);
    }

    /** Exact same-parent held media or separate held FILE, never both. */
    public static OriginalSelection extentSelection(String datasetUri, LanceBlobStageInventory inventory,
            org.pangrova.protocol.v2.LanceBlobAppendBase parent, long metadataBudget, byte[] retirement,
            java.util.List<CatalogObjectMembership.ExactReceipt> receipts,
            Optional<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput> media,
            Optional<org.pangrova.protocol.v2.OriginalArrowRetainedFileInput> file) {
        if (media.isPresent() && file.isPresent()) {
            throw new IllegalArgumentException("Original extent candidate requires one retained input kind");
        }
        var builder = LanceBlobCandidateSelection.newBuilder().setAppendBase(parent);
        media.ifPresent(builder::setRetainedMedia);
        file.ifPresent(builder::setRetainedFile);
        return extentSelection(datasetUri, inventory, builder, metadataBudget, retirement, receipts);
    }

    /** Typed original CREATE selection with no fabricated accepted parent. */
    public static OriginalSelection extentSelection(String datasetUri, LanceBlobStageInventory inventory,
            org.pangrova.protocol.v2.SourcePublicationReservation create, long metadataBudget, byte[] retirement,
            java.util.List<CatalogObjectMembership.ExactReceipt> receipts) {
        return extentSelection(datasetUri, inventory,
                LanceBlobCandidateSelection.newBuilder().setCreateReservation(create),
                metadataBudget, retirement, receipts);
    }

    private static OriginalSelection extentSelection(String datasetUri, LanceBlobStageInventory inventory,
            LanceBlobCandidateSelection.Builder builder, long metadataBudget, byte[] retirement,
            java.util.List<CatalogObjectMembership.ExactReceipt> receipts) {
        if (receipts.size() != inventory.getMembersCount()) {
            throw new IllegalArgumentException("Original extent candidate receipt count differs");
        }
        builder.setClosureProfileValue(2).setInventory(inventory).setMetadataBudgetBytes(metadataBudget)
                .setRetirementResponseSha256(ProtocolChecksums.sha256(retirement).getDigest());
        for (int ordinal = 0; ordinal < receipts.size(); ordinal++) {
            var receipt = NativeDatasetReadReceiptCodec.encodeObject(datasetUri, receipts.get(ordinal));
            switch (inventory.getMembers(ordinal).getRole()) {
                case MANIFEST -> builder.setManifest(receipt);
                case TRANSACTION -> builder.setTransaction(receipt);
                case DATA, MEDIA -> builder.addDataAndMedia(receipt);
                case EXTENT_PACK -> builder.setExtentPack(receipt);
                default -> throw new IllegalArgumentException("Unsupported original extent candidate member");
            }
        }
        return extentSelection(builder.build());
    }

    /** Rehydrate a typed, already retired original selection; the full request is checked on issuance. */
    public static OriginalSelection extentSelection(LanceBlobCandidateSelection selection) {
        if (selection.getClosureProfileValue() != 2 || !selection.hasInventory()
                || selection.hasAppendBase() == selection.hasCreateReservation()
                || !selection.getInventory().hasProducerExtentRoot()) {
            throw new IllegalArgumentException("Missing original extent selection");
        }
        return new OriginalSelection(selection);
    }

    private static void requireInventory(LanceBlobStageInventory inventory, ByteString intent,
            Optional<LanceBlobAppendParent> parent) {
        LanceBlobExtentProfile.requireLegacyInventory(inventory);
        if (inventory.getTransactionUuid().size() != 16 || inventory.getTimestampNanos() <= 0
                || inventory.getPhysicalSchemaSha256().size() != 32 || inventory.getSemanticSchemaSha256().size() != 32
                || !inventory.getPublicationIntentSha256().equals(intent)
                || inventory.getInventorySha256().size() != 32 || !LanceBlobStageEvidence.qualifiedField(inventory)
                || inventory.getRows() <= 0 || inventory.getRows() > MAX_ROWS
                || inventory.getVersion() != Math.addExact(parent.map(value -> value.snapshot().version())
                        .orElse(0L), 1)
                || parent.map(value -> inventory.getRows() <= value.rows()
                        || !inventory.getPhysicalSchemaSha256().equals(value.wire().getSnapshot()
                                .getPhysicalSchemaSha256().getDigest())
                        || !inventory.getSemanticSchemaSha256().equals(value.wire().getSemanticSchemaSha256())
                        || inventory.getBlobFieldIds(0) != value.wire().getBlobFieldId()).orElse(false)) {
            throw new IllegalArgumentException("Invalid bounded original retired Blob inventory");
        }
        requireProducerTree(inventory);
        if (parent.map(value -> value.wire().hasFieldTreeSeal()).orElse(false)
                && !inventory.hasProducerTreeSeal()) {
            throw new IllegalArgumentException("Blob APPEND cannot omit its inherited tree commitment");
        }
    }

    private static void requireMembers(LanceBlobCandidateObserveRequest request) {
        var selection = request.getSelection();
        var inventory = selection.getInventory();
        var data = selection.getDataAndMediaList().iterator();
        long metadataBytes = 0;
        long dataBytes = 0;
        int manifests = 0;
        int transactions = 0;
        int segmentManifests = 0;
        ByteString prior = ByteString.EMPTY;
        for (int ordinal = 0; ordinal < inventory.getMembersCount(); ordinal++) {
            var member = inventory.getMembers(ordinal);
            if (ByteString.unsignedLexicographicalComparator().compare(prior, member.getRelativePathBytes()) >= 0) {
                throw new IllegalArgumentException("Retired candidate differs from original SDK ordinal order");
            }
            prior = member.getRelativePathBytes();
            LanceReadObjectReceipt receipt;
            switch (member.getRole()) {
                case MANIFEST -> {
                    receipt = selection.getManifest();
                    manifests++;
                    metadataBytes = Math.addExact(metadataBytes, member.getSizeBytes());
                }
                case TRANSACTION -> {
                    receipt = selection.getTransaction();
                    transactions++;
                    metadataBytes = Math.addExact(metadataBytes, member.getSizeBytes());
                }
                case SEGMENT_MANIFEST -> {
                    if (!selection.hasSegmentManifest() || !inventory.hasProducerSegmentSeal()) {
                        throw new IllegalArgumentException("Missing original retained segment manifest receipt");
                    }
                    receipt = selection.getSegmentManifest();
                    segmentManifests++;
                    metadataBytes = Math.addExact(metadataBytes, member.getSizeBytes());
                }
                case DATA, MEDIA -> {
                    if (!data.hasNext()) throw new IllegalArgumentException("Missing retired candidate data");
                    receipt = data.next();
                    dataBytes = Math.addExact(dataBytes, member.getSizeBytes());
                }
                default -> throw new IllegalArgumentException("Unknown original candidate member role");
            }
            requireReceipt(request, ordinal, receipt);
        }
        if (data.hasNext() || manifests != 1 || transactions != 1
                || segmentManifests != (selection.hasSegmentManifest() ? 1 : 0)
                || (inventory.hasProducerTreeSeal() && segmentManifests != 1)
                || metadataBytes > selection.getMetadataBudgetBytes() || dataBytes <= 0 || dataBytes > MAX_STAGE_BYTES
                || metadataBytes + dataBytes != inventory.getTotalBytes()) {
            throw new IllegalArgumentException("Incomplete bounded retired candidate member closure");
        }
    }

    private static void requireReceipt(LanceBlobCandidateObserveRequest request, int ordinal,
            LanceReadObjectReceipt receipt) {
        var inventory = request.getSelection().getInventory();
        var member = inventory.getMembers(ordinal);
        var decoded = NativeDatasetReadReceiptCodec.decodeObject(request.getStage().getDatasetUri(), receipt);
        if (!receipt.getRelativePath().equals(member.getRelativePath())
                || !NativeDatasetReadReceiptCodec.checksum(decoded.sha256()).getDigest().equals(member.getSha256())) {
            throw new IllegalArgumentException("Retired candidate receipt differs from original SDK member");
        }
        // The member's original producer invocation is unchanged; the
        // candidate's separately authenticated successor witness is not a
        // standalone member operation. Project only this validation envelope.
        LanceBlobStageMemberCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY,
                LanceBlobStageMemberRequest.newBuilder()
                        .setStage(request.getStage().toBuilder().clearExtentSuccessorWitness()).setOrdinal(ordinal)
                        .setMember(member).setInventorySha256(inventory.getInventorySha256())
                        .setAcknowledgedRevision(receipt.getRevision()).build());
    }

    /**
     * The original retired candidate is immutable. Catalog owners compare this projection without
     * importing generated wire types; only the wire command caller needs the encoded selection.
     */
    public static final class OriginalSelection {
        private final LanceBlobCandidateSelection wire;

        private OriginalSelection(LanceBlobCandidateSelection wire) {
            this.wire = wire;
        }

        public LanceBlobCandidateSelection wireSelection() { return wire; }
        /** Reopen the same previously selected extent inventory without reconstructing receipt identities. */
        public LanceBlobExtentStageSeal.Inventory extentInventory() {
            if (wire.getClosureProfileValue() != 2) {
                throw new IllegalStateException("Original selection is not an extent profile");
            }
            return new LanceBlobExtentStageSeal.Inventory(wire.getInventory());
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof OriginalSelection selection && wire.equals(selection.wire);
        }

        @Override
        public int hashCode() { return wire.hashCode(); }
    }

    /** Stable selection reconstructed solely from the original durable stage and RETIRE proof. */
    public static OriginalSelection selection(LanceBlobStageEvidence.Candidate candidate,
            LanceBlobStageEvidence.Expected grant, byte[] retirement) {
        return selection(candidate, grant, retirement, Optional.empty());
    }

    /** Freeze precisely the original durable candidate and, for APPEND, its accepted parent evidence. */
    public static OriginalSelection selection(LanceBlobStageEvidence.Candidate candidate,
            LanceBlobStageEvidence.Expected grant, byte[] retirement, Optional<LanceBlobAppendParent> parent) {
        return selection(candidate, grant, retirement, parent, Optional.empty());
    }

    /** Retain the exact input witness for the independently observed appended media row. */
    public static OriginalSelection selection(LanceBlobStageEvidence.Candidate candidate,
            LanceBlobStageEvidence.Expected grant, byte[] retirement, Optional<LanceBlobAppendParent> parent,
            Optional<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput> media) {
        return selection(candidate, grant, retirement, parent, media, Optional.empty());
    }

    /** Independently compare the exact appended bytes, without reissuing the retained source read. */
    public static OriginalSelection selection(LanceBlobStageEvidence.Candidate candidate,
            LanceBlobStageEvidence.Expected grant, byte[] retirement, Optional<LanceBlobAppendParent> parent,
            Optional<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput> media,
            Optional<OriginalRetainedFile> file) {
        if (file.isPresent() && (media.isPresent() || parent.isEmpty())) {
            throw new IllegalArgumentException("Retained FILE requires one exclusive APPEND input");
        }
        var builder = LanceBlobCandidateSelection.newBuilder().setInventory(candidate.inventory())
                .setManifest(candidate.manifest()).setTransaction(candidate.transaction())
                .addAllDataAndMedia(candidate.dataAndMedia()).setMetadataBudgetBytes(grant.metadataBytes())
                .setRetirementResponseSha256(ProtocolChecksums.sha256(retirement).getDigest());
        candidate.segmentManifest().ifPresent(builder::setSegmentManifest);
        parent.ifPresent(value -> builder.setAppendBase(value.wire()));
        media.ifPresent(builder::setRetainedMedia);
        file.ifPresent(value -> builder.setRetainedFile(value.wire()));
        return new OriginalSelection(builder.build());
    }

    /** Retain the original canonical media and FILE inputs without exposing their wire variants to storage. */
    public static OriginalSelection selectionFromRetainedInput(LanceBlobStageEvidence.Candidate candidate,
            LanceBlobStageEvidence.Expected grant, byte[] retirement, Optional<LanceBlobAppendParent> parent,
            Optional<LanceOriginalInputCohort.RetainedMedia> media, Optional<OriginalRetainedFile> file) {
        return selection(candidate, grant, retirement, parent,
                media.map(LanceOriginalInputCohort.RetainedMedia::wire), file);
    }

    /** Build observation selection from the same independently elected extent input and original retained members. */
    public static OriginalSelection extentSelection(SourcePublicationReservation reservation,
            LanceBlobExtentStageSeal.Inventory inventory, LanceBlobStageAuthority.ExtentInput input,
            long metadataBudget, byte[] retirement, List<ExactReceipt> receipts) {
        var request = input.request().wireRequest();
        if (input.origin() instanceof LanceBlobExtentStageSeal.Genesis) {
            return extentSelection(reservation.base().datasetUri(), inventory.wire(),
                    request.getCreateReservation(), metadataBudget, retirement, receipts);
        }
        var allocation = request.getAllocation();
        var media = allocation.hasRetainedMedia() ? Optional.of(allocation.getRetainedMedia())
                : Optional.<org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput>empty();
        var file = allocation.hasRetainedFile() ? Optional.of(allocation.getRetainedFile())
                : Optional.<org.pangrova.protocol.v2.OriginalArrowRetainedFileInput>empty();
        return extentSelection(reservation.base().datasetUri(), inventory.wire(), request.getAppendBase(),
                metadataBudget, retirement, receipts, media, file);
    }

    /** Verified original bounded observation. The transport wire remains the same exact receipt. */
    public static final class ExtentObservation {
        private final LanceBlobCandidateObserveResult wire;

        private ExtentObservation(LanceBlobCandidateObserveResult wire) { this.wire = wire; }
        public LanceBlobCandidateObserveResult wire() { return wire; }
        public byte[] selectionSha256() { return wire.getSelectionSha256().toByteArray(); }
        public byte[] sha256() { return org.pangrova.common.crypto.Sha256Digests.sha256().digest(wire.toByteArray()); }
        public long rows() { return wire.getRows(); }
        public void requireStoredObserver(SourcePrepareInvocation invocation) {
            LanceBlobCandidateCodec.requireStoredObserver(invocation, wire);
        }
        public void requireObserverCall(OriginalObserverCall call, SourcePrepareInvocation invocation) {
            requireResult(call.issue(invocation), wire);
        }
    }

    /** Reopen the exact result of the existing independently issued observation request. */
    public static ExtentObservation extentObserverResult(LanceBlobCandidateObserveRequest request,
            LanceBlobCandidateObserveResult result) {
        return new ExtentObservation(requireResult(request, result));
    }

    /** Reuse the sole canonical observation decoder and retained-selection verification. */
    public static ExtentObservation requireOriginalExtentResult(OriginalSelection selection, byte[] original) {
        return new ExtentObservation(requireOriginalResult(selection, original));
    }

    /** Reopen canonical original response bytes, preserving its precise selected candidate. */
    public static LanceBlobCandidateObserveResult requireOriginalResult(OriginalSelection selection,
            byte[] original) {
        if (original == null || original.length == 0 || original.length > MAX_OBSERVATION_BYTES) {
            throw new IllegalArgumentException("Original Blob candidate observation exceeds its bound");
        }
        try {
            var result = LanceBlobCandidateObserveResult.parseFrom(original);
            if (!Arrays.equals(original, result.toByteArray()) || !result.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Noncanonical original Blob candidate observation");
            }
            return requireObservation(selection.wireSelection(), result);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Blob candidate observation", malformed);
        }
    }

    /** Reopen the original bounded observation as catalog evidence, without exposing response-wire decoding. */
    public static LanceBlobStageAuthority.ObservedCandidate observeOriginal(LanceBlobStageEvidence.Candidate candidate,
            String observerEndpoint, OriginalSelection selection, byte[] original) {
        return new LanceBlobStageAuthority.ObservedCandidate(candidate, observerEndpoint,
                requireOriginalResult(selection, original));
    }

    /** Require the independently joined observation of the original complete candidate. */
    public static LanceBlobCandidateObserveResult requireResult(LanceBlobCandidateObserveRequest request,
            LanceBlobCandidateObserveResult result) {
        requireRequest(request);
        if (request.hasOriginalObserver() != result.hasOriginalObserver()
                || (request.hasOriginalObserver()
                        && !request.getOriginalObserver().equals(result.getOriginalObserver()))) {
            throw new IllegalArgumentException("Blob observation does not join its original observer invocation");
        }
        return requireObservation(request.getSelection(), result);
    }

    private static LanceBlobCandidateObserveResult requireObservation(LanceBlobCandidateSelection selection,
            LanceBlobCandidateObserveResult result) {
        boolean extent = selection.getClosureProfileValue() == 2;
        if (!extent) {
            LanceBlobExtentProfile.requireLegacyCandidate(selection);
            LanceBlobExtentProfile.requireLegacyObservation(result);
        }
        var inventory = selection.getInventory();
        if (!result.getSdkJoined()
                || !result.getSelectionSha256().equals(ProtocolChecksums.sha256(selection.toByteArray()).getDigest())
                || !result.getInventorySha256().equals(inventory.getInventorySha256())
                || !result.getPhysicalSchemaSha256().equals(inventory.getPhysicalSchemaSha256())
                || !result.getSemanticSchemaSha256().equals(inventory.getSemanticSchemaSha256())
                || result.getRows() != inventory.getRows()) {
            throw new IllegalArgumentException(
                    "SDK candidate observation differs from its original retained selection");
        }
        if (extent) {
            if (result.getClosureProfileValue() != 2 || !result.getUnknownFields().asMap().isEmpty()
                    || result.getFieldRowsCount() != 1 || !result.getFieldRows(0).hasFieldId()
                    || result.getFieldRows(0).getFieldId() != inventory.getBlobFieldIds(0)
                    || !result.getFieldRows(0).hasExtentRoot()
                    || !result.getFieldRows(0).getExtentRoot().equals(inventory.getProducerExtentRoot())
                    || !result.getFieldRows(0).getRowsSha256().isEmpty()
                    || result.getFieldRows(0).hasSegmentSeal() || result.getFieldRows(0).hasTreeSeal()
                    || !result.getFieldRows(0).getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Independent extent observation differs from exact producer root");
            }
            return result;
        }
        requireOriginalFieldRows(inventory, result);
        if (selection.hasAppendBase() && selection.getAppendBase().hasFieldSegmentSeal()
                && !result.getFieldRows(0).hasSegmentSeal()) {
            throw new IllegalArgumentException("Blob APPEND cannot omit its inherited segment commitment");
        }
        if (selection.hasAppendBase() && selection.getAppendBase().hasFieldTreeSeal()
                && !result.getFieldRows(0).hasTreeSeal()) {
            throw new IllegalArgumentException("Blob APPEND cannot omit its inherited tree commitment");
        }
        return result;
    }

    /** Validate the optional V2 root without admitting a new authority or larger original row extent. */
    static void requireSegmentSeal(long rows, LanceBlobRowSegmentSeal seal) {
        if (rows <= 0 || rows > MAX_ROWS || seal.getFormatVersion() != SEGMENT_FORMAT_VERSION
                || seal.getSegmentCount() != (rows + SEGMENT_ROWS - 1) / SEGMENT_ROWS
                || seal.getRootSha256().size() != 32 || !seal.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Invalid original managed Blob segment seal");
        }
    }

    /** V3 corroborates the same bounded stable-row facts; it is not a scalable read grant. */
    static void requireTreeSeal(long rows, LanceBlobRowTreeSeal seal) {
        if (rows <= 0 || rows > MAX_ROWS || seal.getFormatVersion() != 3
                || seal.getPeakCount() != Long.bitCount(rows / SEGMENT_ROWS)
                        + (rows % SEGMENT_ROWS == 0 ? 0 : 1)
                || seal.getRootSha256().size() != 32 || !seal.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Invalid original managed Blob tree seal");
        }
    }

    static void requireProducerTree(LanceBlobStageInventory inventory) {
        if (inventory.hasProducerTreeSeal()) {
            requireTreeSeal(inventory.getRows(), inventory.getProducerTreeSeal());
            if (!inventory.hasProducerSegmentSeal()) {
                throw new IllegalArgumentException("Blob tree proof cannot replace the original segment commitment");
            }
            requireSegmentSeal(inventory.getRows(), inventory.getProducerSegmentSeal());
        }
    }

    /** The original V1 field witness must remain exact during both observation and parent replay. */
    static void requireOriginalFieldRows(LanceBlobStageInventory inventory, LanceBlobCandidateObserveResult result) {
        LanceBlobExtentProfile.requireLegacyInventory(inventory);
        LanceBlobExtentProfile.requireLegacyObservation(result);
        if (!LanceBlobStageEvidence.qualifiedField(inventory)
                || result.getFieldRowsCount() != inventory.getBlobFieldIdsCount()) {
            throw new IllegalArgumentException("SDK candidate field rows differ from the original inventory field");
        }
        var field = result.getFieldRows(0);
        if (field.hasSegmentSeal()) {
            requireSegmentSeal(inventory.getRows(), field.getSegmentSeal());
        }
        if (inventory.hasProducerSegmentSeal()) {
            var expected = inventory.getProducerSegmentSeal();
            requireSegmentSeal(inventory.getRows(), expected);
            if (!field.hasSegmentSeal() || !java.security.MessageDigest.isEqual(
                    expected.getRootSha256().toByteArray(), field.getSegmentSeal().getRootSha256().toByteArray())) {
                throw new IllegalArgumentException("SDK candidate segment root differs from its original producer");
            }
        }
        requireProducerTree(inventory);
        if (field.hasTreeSeal()) {
            requireTreeSeal(inventory.getRows(), field.getTreeSeal());
        }
        if (field.hasTreeSeal() != inventory.hasProducerTreeSeal()
                || (field.hasTreeSeal() && (!field.hasSegmentSeal()
                        || !field.getTreeSeal().equals(inventory.getProducerTreeSeal())))) {
            throw new IllegalArgumentException("SDK candidate tree root differs from its original producer");
        }
        if (!field.hasFieldId() || field.getFieldId() != inventory.getBlobFieldIds(0)
                || field.getRowsSha256().size() != 32 || !field.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("SDK candidate field rows differ from the original inventory field");
        }
    }
}
