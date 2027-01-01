package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobExtentLookup.Catalog;
import org.pangrova.protocol.catalog.LanceBlobExtentLookup.Proofs;
import org.pangrova.protocol.catalog.LanceBlobExtentLookup.Receipts;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.PriorExtent;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort.InputRequest;
import org.pangrova.protocol.v2.LanceBlobLegacyMemberOrigin;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member.Role;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Canonical original extent CREATE, bounded conversion and APPEND inputs. Does not acquire source holds. */
@Internal
public final class LanceBlobExtentInput {
    private LanceBlobExtentInput() {}

    public record OriginMember(ExactReceipt receipt, String membershipId, long version, String role) {
        public OriginMember {
            Objects.requireNonNull(receipt);
            if (!Sha256Digests.isSha256Hex(membershipId) || version <= 0
                    || !("DATA".equals(role) || "MEDIA".equals(role))) {
                throw new IllegalStateException(
                        "Original accepted Blob extent parent evidence is unavailable or differs");
            }
        }

        public int roleNumber() { return Role.valueOf(role).getNumber(); }
    }

    /** Join the original complete, bounded legacy cohort with the independently retained creators. */
    public static LanceBlobStageAuthority.ExtentInput convert(InputRequest original, AcceptedSourceClosure closure,
            PriorExtent prior, List<OriginMember> members) {
        var parent = original.appendParent().orElseThrow();
        var retained = members.stream().map(OriginMember::receipt).toList();
        if (!closure.publication().equals(SourceRetentionIdentity.from(parent.snapshot()))
                || !parent.members().equals(retained) || parent.rows() != prior.rows()
                || parent.wire().getBlobFieldId() != prior.field()
                || !parent.wire().getSemanticSchemaSha256().equals(prior.semanticSchema())
                || parent.memberBytes() != prior.bytes()
                || Math.addExact(parent.rows(), original.rows()) > LanceBlobAppendParent.MAX_ROWS
                || !prior.packSha256().isEmpty()) {
            throw new IllegalArgumentException(
                    "Original extent origins differ from the bounded accepted legacy parent");
        }
        var input = original.wireRequest().toBuilder()
                .setClosureProfile(LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK);
        var wireParent = parent.wire().toBuilder();
        for (int ordinal = 0; ordinal < members.size(); ordinal++) {
            var origin = members.get(ordinal);
            wireParent.addLegacyOrigins(LanceBlobLegacyMemberOrigin.newBuilder()
                    .setRelativePath(parent.wire().getReceipts().getObjects(ordinal).getRelativePath())
                    .setRole(origin.roleNumber()).setCreatedVersion(origin.version())
                    .setCreatedIntentSha256(ByteString.copyFrom(HexFormat.of().parseHex(origin.membershipId()))));
        }
        var request = input.setAppendBase(wireParent).build();
        if (request.getSerializedSize() > 16 * 1024 * 1024) {
            throw new IllegalArgumentException("Original extent conversion input exceeds its existing request bound");
        }
        return new LanceBlobStageAuthority.ExtentInput(new InputRequest(request, original.datasetUri()), prior);
    }

    /** Check that the original immutable binding authorizes an empty CREATE reservation. */
    public static LanceBlobExtentStageSeal.Genesis genesis(byte[] raw, SourcePublicationReservation reservation) {
        try {
            var binding = WriteOutputBinding.parseFrom(raw);
            if (!exactGenesisBinding(binding, raw)
                    || reservation.base().rows() != 0 || reservation.baseSnapshot().isPresent()
                    || reservation.receiptProtocol() != SourcePublicationReservation.WINNER_CHECKSUM_V3) {
                throw new IllegalArgumentException("Original extent CREATE requires its elected eager genesis input");
            }
            return LanceBlobExtentProfile.genesis(reservation, binding.getLance().getCatalog());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original extent CREATE binding", malformed);
        }
    }

    /** Bind the elected input to the exact CREATE reservation with no inherited objects. */
    public static LanceBlobStageAuthority.ExtentInput creation(InputRequest original,
            LanceBlobExtentStageSeal.Genesis genesis) {
        if (original.appendParent().isPresent() || !original.datasetUri().equals(genesis.datasetUri())) {
            throw new IllegalArgumentException("Original extent CREATE cannot inherit data");
        }
        var request = original.wireRequest().toBuilder()
                .setClosureProfile(LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK)
                .setCreateReservation(genesis.reservation()).build();
        if (request.getSerializedSize() > 16 * 1024 * 1024) {
            throw new IllegalArgumentException("Original extent CREATE request exceeds its existing bound");
        }
        return new LanceBlobStageAuthority.ExtentInput(new InputRequest(request, original.datasetUri()), genesis);
    }

    private static boolean exactGenesisBinding(WriteOutputBinding binding, byte[] raw) {
        var lance = binding.getLance();
        return binding.hasLance() && java.util.Arrays.equals(binding.toByteArray(), raw)
                && binding.getUnknownFields().asMap().isEmpty() && lance.getUnknownFields().asMap().isEmpty()
                && lance.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                && lance.getExpectedReadVersion() == 0 && !lance.hasBaseSnapshot()
                && lance.hasOriginalInputAllocation() && !lance.hasOriginalInputTask()
                && !lance.hasOrdinaryFile();
    }

    /** Extract the deployment from the immutable binding before opening the accepted parent. */
    public static Catalog successorCatalog(byte[] raw) {
        try {
            var binding = WriteOutputBinding.parseFrom(raw);
            if (!binding.hasLance() || !java.util.Arrays.equals(binding.toByteArray(), raw)) {
                throw new IllegalArgumentException("Extent successor requires its original immutable write binding");
            }
            return new Catalog(binding.getLance().getCatalog());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original extent successor binding", malformed);
        }
    }

    /** Bind the PREPARING writer to the actual accepted original root. */
    public static Catalog appendCatalog(LanceBlobStageAuthority.ExtentInput input, AcceptedSourceClosure closure,
            PriorExtent prior) {
        var base = input.request().wireRequest().getAppendBase();
        if (base.getClosureProfileValue() != 2 || !base.hasExtentRoot() || !base.hasExtentPack()) {
            throw new IllegalStateException("Original extent append witness requires a typed accepted parent");
        }
        if (!prior.equals(input.origin()) || !closure.extentPack().root().equals(base.getExtentRoot())) {
            throw new IllegalStateException("Original extent append witness differs from actual accepted root");
        }
        return new Catalog(base.getSnapshot().getCatalog());
    }

    private record MediaReceipt(LanceBlobMemberProof proof, LanceReadObjectReceipt receipt) {}

    public record Media(Proofs proofs, Receipts receipts) {
        public void requireExact(Receipts actual) {
            if (!receipts.equals(actual)) {
                throw new IllegalArgumentException("Original extent media differs from its retained creator receipts");
            }
        }
    }

    /** Collect the exact creator proofs and receipts for the elected media carriers. */
    public static Optional<Media> retainedMedia(InputRequest request) {
        var allocation = request.wireRequest().getAllocation();
        if (!allocation.hasRetainedMedia()) return Optional.empty();
        var media = allocation.getRetainedMedia();
        var selection = media.getSelection();
        if (selection.getMemberProofsCount() != selection.getDescriptorObjectsCount()) {
            throw new IllegalArgumentException("Original extent media lacks its exact carrier proofs");
        }
        var selected = new java.util.TreeMap<String, MediaReceipt>();
        for (int i = 0; i < selection.getMemberProofsCount(); i++) {
            putMediaReceipt(selected, selection.getMemberProofs(i), selection.getDescriptorObjects(i));
        }
        if (media.hasPayloadMemberProof()) {
            putMediaReceipt(selected, media.getPayloadMemberProof(), media.getPayload());
        } else {
            var inline = selected.get(media.getPayload().getRelativePath());
            if (inline == null || inline.proof().getRole() != 3 || !inline.receipt().equals(media.getPayload())
                    || media.getOriginalPlan().getBlobDescriptor().getPlacement()
                            != org.pangrova.protocol.v2.LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE) {
                throw new IllegalArgumentException("Original extent inline media lacks its exact DATA carrier");
            }
        }
        return Optional.of(new Media(new Proofs(selected.values().stream().map(MediaReceipt::proof).toList()),
                new Receipts(selected.values().stream().map(MediaReceipt::receipt).toList())));
    }

    private static void putMediaReceipt(java.util.Map<String, MediaReceipt> selected,
            LanceBlobMemberProof proof,
            LanceReadObjectReceipt receipt) {
        var next = new MediaReceipt(proof, receipt);
        var existing = selected.putIfAbsent(proof.getRelativePath(), next);
        if (!proof.getRelativePath().equals(receipt.getRelativePath())
                || (existing != null && !existing.equals(next))) {
            throw new IllegalArgumentException("Original extent media carrier receipts disagree");
        }
    }

    /** Only the canonical original typed APPEND binding may recover the same private OSS route. */
    public static boolean originalOssExtentAppend(byte[] raw) {
        try {
            var output = WriteOutputBinding.parseFrom(raw);
            if (!output.hasLance()) return false;
            var lance = output.getLance();
            if (!lance.getDatasetUri().startsWith("oss://") || !lance.hasBaseSnapshot()
                    || lance.getBaseSnapshot().getClosureProfileValue() != 2) return false;
            if (!java.security.MessageDigest.isEqual(raw, output.toByteArray())
                    || !output.getUnknownFields().asMap().isEmpty() || !lance.getUnknownFields().asMap().isEmpty()
                    || !lance.hasOriginalInputAllocation() || lance.hasOriginalInputTask() || lance.hasOrdinaryFile()
                    || lance.getOriginalInputAllocation().hasRetainedFile()
                    || lance.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                    || lance.getExpectedReadVersion() <= 0) {
                throw new IllegalArgumentException("Invalid original typed OSS Blob APPEND binding");
            }
            if (lance.getOriginalInputAllocation().hasRetainedMedia()) {
                NativeLanceBlobCodec.requireOriginalInput(
                        lance.getOriginalInputAllocation().getRetainedMedia(), lance);
            }
            var reference = org.pangrova.protocol.source.SourceSnapshotCodec.decodeExtent(
                    lance.getBaseSnapshot(), lance.getCatalog());
            if (!reference.datasetUri().equals(lance.getDatasetUri())
                    || reference.version() != lance.getExpectedReadVersion()
                    || reference.exactRevisionScopeSha256().length() != 64
                    || !java.security.MessageDigest.isEqual(reference.schemaSha256(),
                            lance.getSchemaFenceSha256().getDigest().toByteArray())) {
                throw new IllegalArgumentException("Original typed OSS Blob APPEND differs from its exact base");
            }
            return true;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Lance write binding", malformed);
        }
    }
}
