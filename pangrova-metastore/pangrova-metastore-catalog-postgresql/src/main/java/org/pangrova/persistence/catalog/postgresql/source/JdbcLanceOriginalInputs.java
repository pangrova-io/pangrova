package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.persistence.catalog.postgresql.enums.RetainedSourceSnapshotOperation;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort.RetainedMedia;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
import org.pangrova.protocol.catalog.LanceBlobAppendParent;
import org.pangrova.protocol.v2.LanceBlobLegacyMemberOrigin;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
import org.pangrova.protocol.v2.WriteOutputBinding;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.ByteString;
import java.util.HexFormat;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort.InputRequest;

import java.sql.Connection;
import java.sql.SQLException;

/** Independently joins the canonical elected input cohort to its original durable Worker issuances. */
final class JdbcLanceOriginalInputs {
    private JdbcLanceOriginalInputs() {}

    static InputRequest reopen(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) throws SQLException {
        var elected = LanceOriginalInputCohort.reopen(intent.tenantId(), intent.queryId(),
                intent.catalogName() + "." + intent.tableName(), intent.writeOutputBinding(),
                intent.fragments(), reservation, grant,
                JdbcLanceBlobParents.original(c, reservation, intent.writeOutputBinding()));
        return verifyElected(c, intent, reservation, elected);
    }

    /** Same original physical issuance and independent FILE source hold for both destination profiles. */
    private static InputRequest verifyElected(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceOriginalInputCohort.ElectedInputs elected)
            throws SQLException {
        var retained = LanceOriginalInputCohort.retainedFile(
                intent.writeOutputBinding(), intent.queryId(), intent.tenantId());
        for (var winner : elected.issuances()) {
            var issuance = JdbcOriginalWorkerIssuance.requireNativeInputEvent(c, winner);
            if (retained.isPresent()) {
                var file = retained.orElseThrow();
                var scope = DeferredAuthorizationScopeCodec.decode(intent.authorizationReceipt().authorizationScope());
                var reads = scope.permissions().stream().filter(p -> p.privilege() == Privilege.SELECT).toList();
                if (reservation.base().version() <= 0 || elected.issuances().size() != 1
                        || intent.authorizationReceipt().declaration().table().equals(file.source())
                        || reads.size() != 1 || !reads.get(0).table().equals(file.source())
                        || reads.get(0).readMode() != AuthorizedReadMode.RAW_READ
                        || !reads.get(0).columns().equals(java.util.Set.of(file.column()))) {
                    throw new SecurityException("Retained FILE differs from its original deferred SELECT");
                }
                JdbcRetainedStageFile.requireIssued(c, file, issuance);
            }
        }
        retainedMedia(c, intent, reservation, RetainedSourceSnapshotOperation.VALIDATE);
        return elected.request();
    }

    /** First conversion extends the same independently elected bounded legacy cohort, never a different write owner. */
    static LanceBlobStageAuthority.ExtentInput reopenExtent(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) throws SQLException {
        boolean media = LanceOriginalInputCohort.retainedMedia(intent.writeOutputBinding()).isPresent();
        boolean file = LanceOriginalInputCohort.retainedFile(intent.writeOutputBinding(),
                intent.queryId(), intent.tenantId()).isPresent();
        if (reservation.base().version() == 0) {
            if (file || media) {
                throw new IllegalArgumentException("Extent CREATE cannot borrow a retained input");
            }
            return reopenExtentCreation(c, intent, reservation, grant);
        }
        if (JdbcLanceBlobExtentParents.originalIsExtent(c, reservation)) {
            return reopenExtentSuccessor(c, intent, reservation, grant);
        }
        if (file || media) {
            throw new IllegalArgumentException("Legacy retained input APPEND cannot silently convert its parent");
        }
        var original = reopen(c, intent, reservation, grant);
        var parent = original.appendParent().orElseThrow();
        var origins = JdbcLanceBlobExtentParents.originalLegacyOrigins(c, reservation);
        var retained = origins.members().stream().map(JdbcLanceBlobExtentParents.LegacyMemberOrigin::receipt).toList();
        var prior = origins.prior();
        if (!origins.closure().publication().equals(SourceRetentionIdentity.from(parent.snapshot()))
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
        for (int ordinal = 0; ordinal < origins.members().size(); ordinal++) {
            var origin = origins.members().get(ordinal);
            wireParent.addLegacyOrigins(LanceBlobLegacyMemberOrigin.newBuilder()
                    .setRelativePath(parent.wire().getReceipts().getObjects(ordinal).getRelativePath())
                    .setRole(origin.role().getNumber()).setCreatedVersion(origin.version())
                    .setCreatedIntentSha256(ByteString.copyFrom(HexFormat.of().parseHex(origin.membershipId()))));
        }
        var request = input.setAppendBase(wireParent).build();
        if (request.getSerializedSize() > 16 * 1024 * 1024) {
            throw new IllegalArgumentException("Original extent conversion input exceeds its existing request bound");
        }
        return new LanceBlobStageAuthority.ExtentInput(new InputRequest(request, original.datasetUri()), prior);
    }

    private static LanceBlobStageAuthority.ExtentInput reopenExtentCreation(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) throws SQLException {
        try {
            var binding = WriteOutputBinding.parseFrom(intent.writeOutputBinding());
            var lance = binding.getLance();
            if (!exactGenesisBinding(binding, intent)
                    || reservation.base().rows() != 0 || reservation.baseSnapshot().isPresent()
                    || reservation.receiptProtocol() != SourcePublicationReservation.WINNER_CHECKSUM_V3) {
                throw new IllegalArgumentException("Original extent CREATE requires its elected eager genesis input");
            }
            var original = reopen(c, intent, reservation, grant);
            if (original.appendParent().isPresent() || !original.datasetUri().equals(reservation.base().datasetUri())) {
                throw new IllegalArgumentException("Original extent CREATE cannot inherit data");
            }
            var genesis = LanceBlobExtentProfile.genesis(reservation, lance.getCatalog());
            var request = original.wireRequest().toBuilder()
                    .setClosureProfile(LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK)
                    .setCreateReservation(genesis.reservation()).build();
            if (request.getSerializedSize() > 16 * 1024 * 1024) {
                throw new IllegalArgumentException("Original extent CREATE request exceeds its existing bound");
            }
            return new LanceBlobStageAuthority.ExtentInput(new InputRequest(request, original.datasetUri()), genesis);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original extent CREATE binding", malformed);
        }
    }

    private static boolean exactGenesisBinding(WriteOutputBinding binding, WriteCommitEntry intent) {
        var lance = binding.getLance();
        return binding.hasLance() && java.util.Arrays.equals(binding.toByteArray(), intent.writeOutputBinding())
                && binding.getUnknownFields().asMap().isEmpty() && lance.getUnknownFields().asMap().isEmpty()
                && lance.getOperation() == LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                && lance.getExpectedReadVersion() == 0 && !lance.hasBaseSnapshot()
                && lance.hasOriginalInputAllocation() && !lance.hasOriginalInputTask()
                && !lance.hasOrdinaryFile();
    }

    private static LanceBlobStageAuthority.ExtentInput reopenExtentSuccessor(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) throws SQLException {
        try {
            var binding = WriteOutputBinding.parseFrom(intent.writeOutputBinding());
            if (!binding.hasLance() || !java.util.Arrays.equals(binding.toByteArray(), intent.writeOutputBinding())) {
                throw new IllegalArgumentException("Extent successor requires its original immutable write binding");
            }
            var parent = JdbcLanceBlobExtentParents.originalSuccessor(c, reservation, binding.getLance().getCatalog());
            var elected = LanceOriginalInputCohort.reopenExtentSuccessor(intent.tenantId(), intent.queryId(),
                    intent.catalogName() + "." + intent.tableName(), intent.writeOutputBinding(),
                    intent.fragments(), reservation, grant, parent);
            var verified = verifyElected(c, intent, reservation, elected);
            var allocation = verified.wireRequest().getAllocation();
            if (allocation.hasRetainedMedia()) {
                requireExtentMediaReceipts(c, reservation, allocation.getRetainedMedia());
            }
            return new LanceBlobStageAuthority.ExtentInput(verified, parent.prior());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original extent successor binding", malformed);
        }
    }

    private record MediaReceipt(org.pangrova.protocol.v2.LanceBlobMemberProof proof,
            org.pangrova.protocol.v2.LanceReadObjectReceipt receipt) {}

    /** Original held source is already authorized; re-open each selected creator receipt from that same closure. */
    private static void requireExtentMediaReceipts(Connection c, SourcePublicationReservation reservation,
            org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput media) throws SQLException {
        var reference = reservation.baseSnapshot().orElseThrow();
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
        var actual = JdbcLanceBlobExtentSelectedMembers.selected(c, reference,
                selected.values().stream().map(MediaReceipt::proof).toList());
        if (!actual.equals(selected.values().stream().map(MediaReceipt::receipt).toList())) {
            throw new IllegalArgumentException("Original extent media differs from its retained creator receipts");
        }
    }

    private static void putMediaReceipt(java.util.Map<String, MediaReceipt> selected,
            org.pangrova.protocol.v2.LanceBlobMemberProof proof,
            org.pangrova.protocol.v2.LanceReadObjectReceipt receipt) {
        var next = new MediaReceipt(proof, receipt);
        var existing = selected.putIfAbsent(proof.getRelativePath(), next);
        if (!proof.getRelativePath().equals(receipt.getRelativePath())
                || (existing != null && !existing.equals(next))) {
            throw new IllegalArgumentException("Original extent media carrier receipts disagree");
        }
    }

    // The normal preparation transaction already enforces current deferred
    // authorization. Independently require the actual same-table RAW_READ
    // observation and original pin, rather than borrowing write permission.
    private static void requireSource(WriteCommitEntry intent, SourcePublicationReservation reservation,
            RetainedMedia media) {
        var scope = DeferredAuthorizationScopeCodec.decode(intent.authorizationReceipt().authorizationScope());
        var table = intent.authorizationReceipt().declaration().table();
        if (!intent.queryId().equals(media.executionId()) || !intent.tenantId().equals(media.source().tenant())
                || !SourceRetentionIdentity.from(media.source()).equals(
                        SourceRetentionIdentity.from(reservation.baseSnapshot().orElseThrow()))
                || !reservation.base().tableId().equals(media.source().tableId())
                || scope.permissions().stream().noneMatch(permission -> permission.table().equals(table)
                        && permission.readMode() == AuthorizedReadMode.RAW_READ
                        && permission.privilege() == Privilege.SELECT
                        && permission.columns().equals(java.util.Set.of(media.column())))) {
            throw new SecurityException("Original retained media differs from its deferred read and write source");
        }
    }

    /** The original abort barrier is already durable in this transaction. The selected media
     * source read completed before V156 allocation; absence of a V269 stage proves no later
     * private media producer (or candidate observer) was dispatched. An issued stage must
     * independently prove both the original producer retirement and the exact joined candidate reader. */
    static void releaseAfterUnissuedAbort(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation) throws SQLException {
        if (reservation.base().version() == 0) return;
        var retained = LanceOriginalInputCohort.retainedMedia(intent.writeOutputBinding());
        if (retained.isPresent() && (JdbcLanceBlobStages.reopen(c, reservation).isEmpty()
                || JdbcLanceBlobStages.originalReadersJoined(c, reservation))) {
            var media = retained.orElseThrow();
            requireSource(intent, reservation, media);
            JdbcRetainedSourceSnapshotAuthority.apply(c, new SourceSnapshot(reservation.base(),
                    reservation.baseSnapshot().orElseThrow()), media.owner(), RetainedSourceSnapshotOperation.RELEASE);
        }
    }

    static void retainedMedia(Connection c, WriteCommitEntry intent, SourcePublicationReservation reservation,
            RetainedSourceSnapshotOperation operation) throws SQLException {
        if (operation != RetainedSourceSnapshotOperation.VALIDATE
                && operation != RetainedSourceSnapshotOperation.RELEASE) {
            throw new IllegalArgumentException("Original input can only reopen or release its retained source");
        }
        var retained = LanceOriginalInputCohort.retainedMedia(intent.writeOutputBinding());
        if (retained.isPresent()) {
            var media = retained.orElseThrow();
            requireSource(intent, reservation, media);
            if (operation == RetainedSourceSnapshotOperation.RELEASE
                    && !JdbcLanceBlobStages.originalReadersJoined(c, reservation)) {
                return; // Historical or unconfirmed independent reader remains held.
            }
            JdbcRetainedSourceSnapshotAuthority.apply(c, new SourceSnapshot(reservation.base(),
                    reservation.baseSnapshot().orElseThrow()), media.owner(), operation);
        }
    }
}
