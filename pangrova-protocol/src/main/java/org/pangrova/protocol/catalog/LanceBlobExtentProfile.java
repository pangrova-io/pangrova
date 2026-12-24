package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.OriginalBlobCreateScope;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LanceBlobAppendBase;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobCandidateSelection;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobSelection;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

/** Explicit structural extent-profile evidence; no producer, provider grant or catalog acceptance. */
public final class LanceBlobExtentProfile {
    private static final long MAX_STRUCTURAL_ROWS = 1L << 32;
    private static final long MAX_DATA_OBJECTS = SourceExactClosureAck.MAX_DATA_OBJECTS;
    private static final long MAX_PACK_BYTES = 1024 * 1024;

    private LanceBlobExtentProfile() {}

    /** Only the canonical original typed APPEND binding may recover the same private OSS route. */
    public static boolean isOriginalOssExtentAppend(byte[] raw) {
        try {
            var output = WriteOutputBinding.parseFrom(raw);
            if (!output.hasLance()) return false;
            var lance = output.getLance();
            if (!lance.getDatasetUri().startsWith("oss://") || !lance.hasBaseSnapshot()
                    || lance.getBaseSnapshot().getClosureProfileValue() != 2) return false;
            if (!MessageDigest.isEqual(raw, output.toByteArray())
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
            var reference = SourceSnapshotCodec.decodeExtent(
                    lance.getBaseSnapshot(), lance.getCatalog());
            if (!reference.datasetUri().equals(lance.getDatasetUri())
                    || reference.version() != lance.getExpectedReadVersion()
                    || reference.exactRevisionScopeSha256().length() != 64
                    || !MessageDigest.isEqual(reference.schemaSha256(),
                            lance.getSchemaFenceSha256().getDigest().toByteArray())) {
                throw new IllegalArgumentException("Original typed OSS Blob APPEND differs from its exact base");
            }
            return true;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original Lance write binding", malformed);
        }
    }

    /** Stable append-only source identity, distinct from an individual accepted version. */
    public static byte[] sourceScope(AcceptedSourceSnapshot snapshot) {
        StorageObjectScope.requireRemoteProvider(snapshot.datasetUri());
        if (snapshot.acceptedOriginRevision() != snapshot.deployment().revision()
                || !Sha256Digests.isSha256Hex(snapshot.exactRevisionScopeSha256())) {
            throw new IllegalArgumentException("Extent source requires its current original exact deployment");
        }
        return sourceScope(snapshot.deployment().catalog(), snapshot.deployment().incarnation(),
                snapshot.acceptedOriginRevision(), snapshot.tenant(), snapshot.tableId(), snapshot.generation(),
                snapshot.datasetUri(), snapshot.schemaSha256(),
                HexFormat.of().parseHex(snapshot.exactRevisionScopeSha256()));
    }

    /** Same canonical source scope from the original empty definition before write reservation. */
    public static byte[] sourceScope(OriginalBlobCreateScope creation) {
        var table = creation.table();
        var deployment = creation.deployment();
        return sourceScope(deployment.catalog(), deployment.incarnation(), deployment.revision(),
                table.key().tenant(), table.tableId(), table.generation(), table.datasetUri(), table.schemaSha256(),
                HexFormat.of().parseHex(creation.exactRevisionScopeSha256()));
    }

    /** Exactly the same stable source domain, from a real CREATE allocation, not a parent. */
    public static byte[] sourceScope(LanceBlobExtentStageSeal.Genesis creation) {
        var catalog = creation.catalog();
        var reservation = creation.reservation();
        return sourceScope(catalog.getCatalogName(), catalog.getCatalogIncarnationId(), catalog.getCatalogRevision(),
                reservation.getTenantId(), reservation.getTableId(), reservation.getTableGeneration(),
                creation.datasetUri(), creation.physicalSchema().toByteArray(),
                reservation.getExactRevisionScopeSha256().toByteArray());
    }

    private static byte[] sourceScope(String catalog, String incarnation, long revision, String tenant,
            String table, long generation, String uri, byte[] schema, byte[] scope) {
        var proof = Sha256Digests.sha256();
        proof.update("pangrova.lance.managed-blob.stable-source.v1\0".getBytes(StandardCharsets.UTF_8));
        text(proof, catalog);
        text(proof, incarnation);
        number(proof, revision);
        text(proof, tenant);
        text(proof, table);
        number(proof, generation);
        text(proof, uri);
        proof.update(schema);
        proof.update(scope);
        return proof.digest();
    }

    /** Rehydrate only the existing durable version-zero CREATE reservation. */
    public static LanceBlobExtentStageSeal.Genesis genesis(
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation,
            CatalogExecutionBinding catalog) {
        return new LanceBlobExtentStageSeal.Genesis(catalog, createReservation(reservation),
                reservation.base().datasetUri(), ByteString.copyFrom(reservation.base().schemaSha256()));
    }

    static org.pangrova.protocol.v2.SourcePublicationReservation createReservation(
            org.pangrova.connector.api.metadata.SourcePublicationReservation reservation) {
        if (reservation.base().version() != 0 || reservation.base().rows() != 0
                || reservation.baseSnapshot().isPresent()
                || reservation.receiptProtocol()
                        != org.pangrova.connector.api.metadata.SourcePublicationReservation.WINNER_CHECKSUM_V3
                || !Sha256Digests.isSha256Hex(reservation.exactRevisionScopeSha256())) {
            throw new IllegalArgumentException("Original Blob genesis requires the durable CREATE reservation");
        }
        return org.pangrova.protocol.v2.SourcePublicationReservation.newBuilder()
                .setTableId(reservation.base().tableId()).setTableGeneration(reservation.base().generation())
                .setTenantId(reservation.base().key().tenant())
                .setManifestRelativePath(reservation.manifestRelativePath())
                .setExactRevisionScopeSha256(ByteString.copyFrom(
                        HexFormat.of().parseHex(reservation.exactRevisionScopeSha256()))).build();
    }

    static void requireGenesisFields(CatalogExecutionBinding catalog,
            org.pangrova.protocol.v2.SourcePublicationReservation reservation, String datasetUri,
            ByteString physicalSchema) {
        StorageObjectScope.requireRemoteProvider(datasetUri);
        if (catalog == null || reservation == null || physicalSchema == null || physicalSchema.size() != 32
                || !catalog.getUnknownFields().asMap().isEmpty()
                || catalog.getCatalogName().isBlank() || !"lance".equals(catalog.getConnectorProvider())
                || catalog.getCatalogIncarnationId().isBlank() || catalog.getCatalogRevision() <= 0
                || !reservation.getUnknownFields().asMap().isEmpty() || reservation.hasBaseSnapshot()
                || reservation.getTableId().isBlank() || reservation.getTenantId().isBlank()
                || reservation.getTableGeneration() <= 0 || reservation.getExactRevisionScopeSha256().size() != 32
                || !reservation.getManifestRelativePath().matches("_pangrova/prepared/[0-9a-f]{64}\\.manifest")) {
            throw new IllegalArgumentException("Invalid original version-zero Blob CREATE reservation");
        }
        NativeDatasetReadReceiptCodec.digest(catalog.getConfigurationFingerprint());
    }

    /** Worker structural CREATE identity; no provider grant or persisted reservation is inferred. */
    public static LanceBlobExtentStageSeal.Genesis genesis(LanceBlobStageControlRequest stage) {
        var input = stage.getInput();
        if (!stage.hasInput() || input.getClosureProfileValue() != 2 || !input.hasCreateReservation()
                || !input.getUnknownFields().asMap().isEmpty() || input.hasAppendBase() || !input.hasAllocation()
                || input.getAllocation().hasRetainedMedia()
                || input.getAllocation().hasRetainedFile() || stage.hasExtentSuccessorWitness()
                || input.getRows() <= 0 || input.getRows() > LanceBlobAppendParent.MAX_ROWS
                || input.getMetadataBytes() < MAX_PACK_BYTES) throw unsupported();
        var schema = input.getAllocation().getDatasetSchemaFenceSha256();
        NativeDatasetReadReceiptCodec.digest(schema);
        return genesis(stage, input.getCreateReservation(), schema.getDigest());
    }

    /** Exact original CREATE identity for the independently observed physical schema. */
    public static LanceBlobExtentStageSeal.Genesis genesis(LanceBlobStageControlRequest stage,
            org.pangrova.protocol.v2.SourcePublicationReservation reservation, ByteString schema) {
        var creation = new LanceBlobExtentStageSeal.Genesis(stage.getCatalog(), reservation,
                stage.getDatasetUri(), schema);
        String intent = HexFormat.of().formatHex(stage.getPublicationIntentSha256().toByteArray());
        if (stage.getClosureProfileValue() != 2 || stage.hasExtentSuccessorWitness()
                || !reservation.getTenantId().equals(stage.getSecurity().getTenantId())
                || !reservation.getExactRevisionScopeSha256().equals(stage.getExactRevisionScopeSha256())
                || !reservation.getManifestRelativePath().equals("_pangrova/prepared/" + intent + ".manifest")) {
            throw new IllegalArgumentException("Blob CREATE differs from its original invocation and reservation");
        }
        return creation;
    }

    /** Verify the version-one root against its original CREATE reservation, without granting publication. */
    public static void requireGenesisRoot(LanceBlobExtentRoot root, LanceBlobExtentStageSeal.Genesis creation) {
        if (root.getFormatVersion() != 1 || !root.getUnknownFields().asMap().isEmpty()
                || root.getVersion() != 1 || !validGenesisBounds(root)
                || !validExtentBounds(root) || !validExtentDigests(root) || !root.getParentPackSha256().isEmpty()
                || !root.getSourceScopeSha256().equals(creation.stableScope())
                || !creation.reservation().getManifestRelativePath().equals("_pangrova/prepared/"
                        + HexFormat.of().formatHex(root.getPublicationIntentSha256().toByteArray()) + ".manifest")) {
            throw new IllegalArgumentException("Invalid staged original Blob genesis");
        }
    }

    /** Structural typed extent descriptor and exact accepted source; never an admission decision. */
    public static void requireRoot(LanceBlobExtentRoot root, AcceptedSourceSnapshot snapshot) {
        if (root.getFormatVersion() != 1 || !root.getUnknownFields().asMap().isEmpty()
                || root.getVersion() != snapshot.version() || root.getVersion() < 1
                || (root.getVersion() == 1 && !validGenesisBounds(root))
                || !validExtentBounds(root) || !validExtentDigests(root)
                || !MessageDigest.isEqual(root.getSourceScopeSha256().toByteArray(), sourceScope(snapshot))
                || !MessageDigest.isEqual(root.getPublicationIntentSha256().toByteArray(),
                        HexFormat.of().parseHex(snapshot.membershipId()))) {
            throw new IllegalArgumentException("Invalid typed original Blob extent descriptor");
        }
    }

    /** A staged successor uses the exact stable identity of its accepted original parent. */
    static void requireSuccessorRoot(LanceBlobExtentRoot root, AcceptedSourceSnapshot parent, String intent) {
        if (root.getFormatVersion() != 1 || !root.getUnknownFields().asMap().isEmpty()
                || root.getVersion() != Math.addExact(parent.version(), 1)
                || !validExtentBounds(root) || !validExtentDigests(root)
                || !MessageDigest.isEqual(root.getSourceScopeSha256().toByteArray(), sourceScope(parent))
                || !MessageDigest.isEqual(root.getPublicationIntentSha256().toByteArray(),
                        HexFormat.of().parseHex(intent))) {
            throw new IllegalArgumentException("Invalid staged Blob extent successor");
        }
    }

    private static boolean validGenesisBounds(LanceBlobExtentRoot root) {
        return root.getParentPackSha256().isEmpty() && root.getRows() <= LanceBlobAppendParent.MAX_ROWS
                && root.getDataObjects() <= LanceBlobAppendParent.MAX_MEMBERS
                && root.getDataBytes() <= LanceBlobCandidateCodec.MAX_STAGE_BYTES;
    }

    private static boolean validExtentBounds(LanceBlobExtentRoot root) {
        return root.getRows() > 0 && root.getRows() <= MAX_STRUCTURAL_ROWS
                && root.getDataObjects() > 0 && root.getDataObjects() <= MAX_DATA_OBJECTS
                && root.getDataBytes() > 0 && root.hasBlobFieldId() && root.getBlobFieldId() >= 0
                && root.getPackIndexBytes() > 0 && root.getPackIndexBytes() <= 64 * 1024
                && root.getPackBytes() > root.getPackIndexBytes() && root.getPackBytes() <= MAX_PACK_BYTES;
    }

    private static boolean validExtentDigests(LanceBlobExtentRoot root) {
        return root.getSourceScopeSha256().size() == 32 && root.getPublicationIntentSha256().size() == 32
                && root.getRowRootSha256().size() == 32 && root.getMemberRootSha256().size() == 32
                && root.getPackIndexSha256().size() == 32 && root.getPackSha256().size() == 32
                && (root.getParentPackSha256().isEmpty() || root.getParentPackSha256().size() == 32);
    }

    /** Prevent old manifest-only consumers from interpreting a new accepted root. */
    public static void requireLegacySnapshot(AcceptedSourceSnapshotRef value) {
        if (value.getClosureProfileValue() != 0) {
            throw unsupported();
        }
    }

    /** The legacy complete membership digest never represents an extent-pack root. */
    public static void requireLegacyReceipts(LancePartitionReadReceipts value) {
        if (value.getClosureProfileValue() != 0 || value.hasExtentRoot() || value.hasExtentPack()
                || value.getMemberProofsCount() != 0 || !value.getExtentRoleSha256().isEmpty()) {
            throw unsupported();
        }
    }

    static void requireLegacyBlobSelection(LanceBlobSelection value) {
        requireLegacySnapshot(value.getAcceptedSnapshot());
        if (value.getClosureProfileValue() != 0 || value.hasExtentRoot() || value.hasExtentPack()
                || value.getMemberProofsCount() != 0 || !value.getExtentRoleSha256().isEmpty()) {
            throw unsupported();
        }
    }

    static void requireLegacyAppend(LanceBlobAppendBase value) {
        requireLegacySnapshot(value.getSnapshot());
        requireLegacyReceipts(value.getReceipts());
        if (value.getClosureProfileValue() != 0 || value.hasExtentRoot() || value.hasExtentPack()
                || value.getLegacyOriginsCount() != 0) {
            throw unsupported();
        }
    }

    /** Exact bounded first migration uses the original complete legacy proof, not a downgraded P2 parent. */
    static LanceBlobAppendParent requireMigrationParent(LanceBlobAppendBase base, CatalogExecutionBinding catalog,
            String datasetUri, String scope) {
        var legacy = LanceBlobAppendParent.decode(base.toBuilder().clearLegacyOrigins().build(), catalog, datasetUri,
                scope);
        var origins = base.getLegacyOriginsList();
        var receipts = base.getReceipts().getObjectsList();
        if (origins.isEmpty() || origins.size() != receipts.size()) throw unsupported();
        for (int ordinal = 0; ordinal < origins.size(); ordinal++) {
            var origin = origins.get(ordinal);
            var path = receipts.get(ordinal).getRelativePath();
            boolean validRole = origin.getRole() == 3 && path.startsWith("data/")
                    || origin.getRole() == 4 && path.startsWith("_blobs/");
            if (!origin.getUnknownFields().asMap().isEmpty() || !origin.getRelativePath().equals(path)
                    || !validRole || origin.getCreatedVersion() <= 0
                    || origin.getCreatedVersion() > legacy.snapshot().version()
                    || origin.getCreatedIntentSha256().size() != 32
                    || (origin.getCreatedVersion() == legacy.snapshot().version()
                            && !MessageDigest.isEqual(origin.getCreatedIntentSha256().toByteArray(),
                                    HexFormat.of().parseHex(legacy.snapshot().membershipId())))) {
                throw new IllegalArgumentException("Original legacy conversion member provenance differs");
            }
        }
        return legacy;
    }

    /** One original parent shape for the first migration or later bounded typed successor. */
    record ExtentAppendParent(AcceptedSourceSnapshot snapshot, LanceBlobExtentStageSeal.PriorExtent prior,
            java.util.Optional<LanceBlobAppendParent> legacy) {
        boolean permitsDelta(long rows) {
            long limit = legacy.isPresent() ? LanceBlobAppendParent.MAX_ROWS : MAX_STRUCTURAL_ROWS;
            return rows > 0 && rows <= LanceBlobAppendParent.MAX_ROWS && rows <= limit - prior.rows();
        }

        /** Only the bounded legacy parent carries a full roster; typed overlap needs Native directory proof. */
        boolean replacesLegacyMember(String uri) {
            return legacy.map(parent -> parent.members().stream().anyMatch(member -> member.uri().equals(uri)))
                    .orElse(false);
        }
    }

    static ExtentAppendParent requireExtentParent(LanceBlobAppendBase base, CatalogExecutionBinding catalog,
            String datasetUri, String scope) {
        if (base.getClosureProfileValue() == 2) {
            var parent = LanceBlobExtentSuccessorParent.decode(base, catalog, datasetUri, scope);
            return new ExtentAppendParent(parent.snapshot(), parent.prior(), java.util.Optional.empty());
        }
        if (base.getClosureProfileValue() != 0) throw unsupported();
        var parent = requireMigrationParent(base, catalog, datasetUri, scope);
        var snapshot = parent.snapshot();
        var prior = new LanceBlobExtentStageSeal.PriorExtent(snapshot.membershipId(),
                com.google.protobuf.ByteString.copyFrom(sourceScope(snapshot)), snapshot.version(), parent.rows(),
                parent.wire().getBlobFieldId(), parent.wire().getSemanticSchemaSha256(), parent.members().size(),
                parent.memberBytes(), com.google.protobuf.ByteString.EMPTY);
        return new ExtentAppendParent(snapshot, prior, java.util.Optional.of(parent));
    }

    static ExtentAppendParent requireExtentInput(LanceBlobStageInputRequest input,
            CatalogExecutionBinding catalog, String datasetUri, String scope) {
        if (input.getClosureProfileValue() != 2 || !input.hasAppendBase() || input.hasCreateReservation()
                || !input.hasAllocation()
                || (input.getAllocation().hasRetainedMedia() && input.getAllocation().hasRetainedFile())
                || input.getMetadataBytes() < MAX_PACK_BYTES) throw unsupported();
        if ((input.getAllocation().hasRetainedFile() || input.getAllocation().hasRetainedMedia())
                && input.getAppendBase().getClosureProfileValue() != 2) {
            throw new IllegalArgumentException("Retained input requires an already typed accepted APPEND parent");
        }
        return requireExtentParent(input.getAppendBase(), catalog, datasetUri, scope);
    }

    static void requireLegacyStage(LanceBlobStageControlRequest value) {
        if (value.getClosureProfileValue() != 0 || value.hasExtentFinalize()
                || (value.hasInput() && (value.getInput().getClosureProfileValue() != 0
                        || value.getInput().hasCreateReservation()))) {
            throw unsupported();
        }
        if (value.hasInput()) {
            if (value.getInput().hasAppendBase()) {
                requireLegacyAppend(value.getInput().getAppendBase());
            }
            var allocation = value.getInput().getAllocation();
            if (allocation.hasRetainedMedia()) {
                if (allocation.getRetainedMedia().hasPayloadMemberProof()) throw unsupported();
                requireLegacyBlobSelection(allocation.getRetainedMedia().getSelection());
            }
            if (allocation.hasRetainedFile()) {
                requireLegacySnapshot(allocation.getRetainedFile().getSourceSnapshot());
            }
        }
    }

    static void requireLegacyInventory(LanceBlobStageInventory value) {
        if (value.getClosureProfileValue() != 0 || value.hasProducerExtentRoot()
                || !value.getProducerExtentRowRootSha256().isEmpty()
                || !value.getOriginalInitialInventorySha256().isEmpty()
                || !value.getVerifiedPrefixReceiptsSha256().isEmpty()
                || value.getMembersList().stream().anyMatch(member ->
                        member.getRole() == LanceBlobStageInventory.Member.Role.EXTENT_PACK)) {
            throw unsupported();
        }
    }

    static void requireLegacyCandidate(LanceBlobCandidateSelection value) {
        requireLegacyInventory(value.getInventory());
        if (value.getClosureProfileValue() != 0 || value.hasExtentPack() || value.hasCreateReservation()) {
            throw unsupported();
        }
        if (value.hasAppendBase()) {
            requireLegacyAppend(value.getAppendBase());
        }
        if (value.hasRetainedMedia()) {
            if (value.getRetainedMedia().hasPayloadMemberProof()) throw unsupported();
            requireLegacyBlobSelection(value.getRetainedMedia().getSelection());
        }
        if (value.hasRetainedFile()) {
            requireLegacySnapshot(value.getRetainedFile().getSourceSnapshot());
        }
    }

    static void requireLegacyObservation(LanceBlobCandidateObserveResult value) {
        if (value.getClosureProfileValue() != 0
                || value.getFieldRowsList().stream().anyMatch(row -> row.hasExtentRoot())) {
            throw unsupported();
        }
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Extent-pack closure profile is not admitted by the original flat reader");
    }

    private static void text(MessageDigest proof, String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        proof.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
        proof.update(bytes);
    }

    private static void number(MessageDigest proof, long value) {
        proof.update(ByteBuffer.allocate(8).putLong(value).array());
    }
}
