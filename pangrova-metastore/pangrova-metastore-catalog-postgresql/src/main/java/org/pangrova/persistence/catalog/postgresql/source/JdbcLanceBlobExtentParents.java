package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.protocol.catalog.LanceBlobExtentSuccessorParent;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.PriorExtent;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceBlobAppendParent;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Private typed rehydration under the existing accepted publication/retention transaction. No read grant. */
final class JdbcLanceBlobExtentParents {
    private static final int LEGACY = 1;
    private static final int EXTENT = 2;
    private static final int MAX_EXTENT_MEMBERS = 259;
    private static final long MAX_LEGACY_BYTES = 256L * 1024 * 1024;
    private static final int MAX_INVENTORY_BYTES = 300 * 1024;
    private static final int MAX_OBSERVATION_BYTES = 1024;
    private static final int EXTENT_WIRE = LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK_VALUE;
    private static final HexFormat HEX = HexFormat.of();

    private JdbcLanceBlobExtentParents() {}

    /** The same accepted original typed root; cumulative totals are never a legacy digest. */
    record ExtentParent(AcceptedSourceClosure closure, PriorExtent prior) {}

    /** The original accepted creator of each bounded legacy receipt, not the current parent version. */
    record LegacyMemberOrigin(ExactReceipt receipt, String membershipId, long version,
            LanceBlobStageInventory.Member.Role role) {
        LegacyMemberOrigin {
            Objects.requireNonNull(receipt);
            if (!Sha256Digests.isSha256Hex(membershipId) || version <= 0
                    || (role != LanceBlobStageInventory.Member.Role.DATA
                            && role != LanceBlobStageInventory.Member.Role.MEDIA)) {
                throw invalid();
            }
        }
    }

    record LegacyOrigins(AcceptedSourceClosure closure, PriorExtent prior, List<LegacyMemberOrigin> members) {
        LegacyOrigins {
            members = List.copyOf(members);
        }
    }

    /** Read only a known P2 root after the caller's original authority admission; historical reads may be pinned. */
    static ExtentParent accepted(Connection c, AcceptedSourceSnapshot reference) throws SQLException {
        return sealed(c, reference, true);
    }

    /** Revalidate the exact typed candidate without accepting it; only its original CAS may advance visibility. */
    static ExtentParent sealed(Connection c, AcceptedSourceSnapshot reference, boolean requireAccepted)
            throws SQLException {
        var header = header(c, reference, EXTENT, requireAccepted);
        var inventory = header.inventory();
        requireExtentShape(header);
        LanceBlobExtentStageSeal.storedInventory(inventory.toByteArray());
        var root = inventory.getProducerExtentRoot();
        requireExtentPack(header, reference);
        var closure = AcceptedSourceClosure.extentPack(reference, header.manifest(), root, header.pack());
        return new ExtentParent(closure, new PriorExtent(reference.membershipId(), root.getSourceScopeSha256(),
                reference.version(), root.getRows(), root.getBlobFieldId(), inventory.getSemanticSchemaSha256(),
                root.getDataObjects(), root.getDataBytes(), root.getPackSha256()));
    }

    private static void requireExtentShape(Header header) {
        var inventory = header.inventory();
        var observed = header.observation();
        if (header.dataBytes() == null || header.pack() == null
                || inventory.getClosureProfileValue() != EXTENT_WIRE || !inventory.hasProducerExtentRoot()
                || observed.getClosureProfileValue() != EXTENT_WIRE
                || !observed.getFieldRows(0).hasExtentRoot()
                || !observed.getFieldRows(0).getRowsSha256().isEmpty()
                || inventory.hasProducerSegmentSeal() || inventory.hasProducerTreeSeal()
                || observed.getFieldRows(0).hasSegmentSeal() || observed.getFieldRows(0).hasTreeSeal()
                || inventory.getOriginalInitialInventorySha256().size() != 32
                || inventory.getVerifiedPrefixReceiptsSha256().size() != 32
                || inventory.getProducerExtentRowRootSha256().size() != 32
                || inventory.getMembersCount() < 4 || inventory.getMembersCount() > MAX_EXTENT_MEMBERS) {
            throw invalid();
        }
    }

    private static void requireExtentPack(Header header, AcceptedSourceSnapshot reference) {
        var inventory = header.inventory();
        var observed = header.observation();
        var root = inventory.getProducerExtentRoot();
        var packMember = inventory.getMembers(inventory.getMembersCount() - 1);
        if (packMember.getRole() != LanceBlobStageInventory.Member.Role.EXTENT_PACK
                || !packMember.getUnknownFields().asMap().isEmpty()
                || !packMember.getSha256().equals(root.getPackSha256())
                || !header.pack().uri().equals(reference.datasetUri() + "/" + packMember.getRelativePath())
                || packMember.getSizeBytes() != root.getPackBytes()
                || !root.equals(observed.getFieldRows(0).getExtentRoot())
                || root.getRows() != header.rows() || root.getDataObjects() != header.dataObjects()
                || root.getDataBytes() != header.dataBytes() || root.getBlobFieldId() != header.field()
                || !root.getRowRootSha256().equals(inventory.getProducerExtentRowRootSha256())
                || !Sha256Digests.equalSha256(header.sealedSha256(), header.pack().sha256())) {
            throw invalid();
        }
    }

    /** The original current APPEND base CAS, not an independent accepted source lookup. */
    static ExtentParent original(Connection c, SourcePublicationReservation reservation) throws SQLException {
        var reference = requireCurrentBase(c, reservation);
        var parent = accepted(c, reference);
        if (parent.prior().rows() != reservation.base().rows()) throw invalid();
        return parent;
    }

    /** Classify the original accepted base under its current head lock; never infer a profile from a failure. */
    static boolean originalIsExtent(Connection c, SourcePublicationReservation reservation) throws SQLException {
        return acceptedIsExtent(c, requireCurrentBase(c, reservation));
    }

    /** Same exact accepted profile classification; callers independently hold the current source owner. */
    static boolean acceptedIsExtent(Connection c, AcceptedSourceSnapshot reference) throws SQLException {
        return acceptedProfile(c, reference).orElseThrow(JdbcLanceBlobExtentParents::invalid) == EXTENT;
    }

    /** Old un-enrolled accepted writes may have no profile; known typed evidence requires exact sealed validation. */
    static boolean acceptedExtentIfEnrolled(Connection c, AcceptedSourceSnapshot reference) throws SQLException {
        return acceptedProfile(c, reference).orElse(0) == EXTENT;
    }

    private static java.util.OptionalInt acceptedProfile(Connection c, AcceptedSourceSnapshot reference)
            throws SQLException {
        requireTransaction(c);
        try (var query = c.prepareStatement("""
                SELECT i.protocol FROM managed_source_publications p
                JOIN managed_source_exact_closure_intents i USING(fingerprint)
                WHERE p.fingerprint=? AND p.state='ACCEPTED'
                """)) {
            query.setString(1, reference.membershipId());
            try (var row = query.executeQuery()) {
                if (!row.next()) return java.util.OptionalInt.empty();
                int profile = row.getInt("protocol");
                if ((profile != LEGACY && profile != EXTENT) || row.next()) throw invalid();
                return java.util.OptionalInt.of(profile);
            }
        }
    }

    /** Reopen only the typed current parent and its exact manifest/pack, not any flat member roster. */
    static LanceBlobExtentSuccessorParent originalSuccessor(Connection c,
            SourcePublicationReservation reservation, CatalogExecutionBinding catalog) throws SQLException {
        var reference = reservation.baseSnapshot().orElseThrow();
        var accepted = original(c, reservation);
        return LanceBlobExtentSuccessorParent.original(reference, accepted.closure(),
                accepted.prior().semanticSchema(), catalog);
    }

    /** First conversion only. Read the complete already bounded V1 closure with each true receipt owner. */
    static LegacyOrigins originalLegacyOrigins(Connection c, SourcePublicationReservation reservation)
            throws SQLException {
        var reference = requireCurrentBase(c, reservation);
        var header = header(c, reference, LEGACY);
        var inventory = header.inventory();
        var field = LanceBlobStageEvidence.acceptedField(reference, inventory.toByteArray());
        requireLegacyShape(header, reservation.base().rows(), field.rows(), field.id());
        var origins = legacyOrigins(c, reference, header.dataObjects());
        var receipts = origins.stream().map(LegacyMemberOrigin::receipt).toList();
        var scope = scope(reference);
        var complete = CatalogObjectMembership.verifyExact(scope, receipts.stream()
                .map(receipt -> new CatalogObjectMembership.Required(receipt.uri(), receipt.revision().sizeBytes()))
                .iterator(), receipts.iterator());
        long bytes = receipts.stream().mapToLong(receipt -> receipt.revision().sizeBytes()).reduce(0L, Math::addExact);
        if (complete.objectCount(scope) != header.dataObjects()
                || !Sha256Digests.equalSha256(complete.digest(scope), header.sealedSha256())
                || bytes <= 0 || bytes > MAX_LEGACY_BYTES) {
            throw invalid();
        }
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(reference), header.manifest(),
                header.dataObjects(), header.sealedSha256());
        var prior = new PriorExtent(reference.membershipId(),
                ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(reference)), reference.version(), header.rows(),
                field.id(), inventory.getSemanticSchemaSha256(), header.dataObjects(),
                bytes, ByteString.EMPTY);
        return new LegacyOrigins(closure, prior, origins);
    }

    private static void requireLegacyShape(Header header, long baseRows, long fieldRows, int fieldId) {
        var inventory = header.inventory();
        var observed = header.observation();
        if (header.dataBytes() != null || header.pack() != null || header.dataObjects() <= 0
                || header.dataObjects() > LanceBlobAppendParent.MAX_MEMBERS
                || header.rows() != baseRows || fieldRows != header.rows()
                || fieldId != header.field() || observed.getClosureProfileValue() != 0
                || observed.getFieldRows(0).hasExtentRoot() || observed.getFieldRows(0).getRowsSha256().size() != 32
                || (inventory.hasProducerSegmentSeal()
                        && !inventory.getProducerSegmentSeal().equals(observed.getFieldRows(0).getSegmentSeal()))
                || (inventory.hasProducerTreeSeal()
                        && !inventory.getProducerTreeSeal().equals(observed.getFieldRows(0).getTreeSeal()))) {
            throw invalid();
        }
    }


    private static List<LegacyMemberOrigin> legacyOrigins(Connection c, AcceptedSourceSnapshot reference,
            long expectedCount) throws SQLException {
        var origins = new ArrayList<LegacyMemberOrigin>();
        try (var query = c.prepareStatement("""
                SELECT r.*,creator.published_version AS origin_version,member.role AS origin_role,
                    creator.fingerprint AS origin_fingerprint
                FROM managed_source_exact_closure_members retained
                JOIN managed_source_exact_closure_receipts r
                    ON r.fingerprint=retained.receipt_fingerprint AND r.relative_path=retained.relative_path
                JOIN managed_source_publications parent ON parent.fingerprint=retained.fingerprint
                JOIN managed_source_publications creator ON creator.fingerprint=r.fingerprint
                JOIN managed_source_exact_closure_intents i ON i.fingerprint=creator.fingerprint
                JOIN managed_source_exact_closure_seals s ON s.fingerprint=creator.fingerprint
                JOIN managed_lance_blob_stage_members member
                    ON member.fingerprint=r.fingerprint AND member.relative_path=r.relative_path
                WHERE retained.fingerprint=? AND creator.state='ACCEPTED'
                    AND creator.published_version<=parent.published_version
                    AND creator.catalog_name=parent.catalog_name
                    AND creator.catalog_incarnation=parent.catalog_incarnation
                    AND creator.catalog_revision=parent.catalog_revision AND creator.tenant_id=parent.tenant_id
                    AND creator.table_id=parent.table_id AND creator.generation=parent.generation
                    AND creator.dataset_uri=parent.dataset_uri AND creator.schema_sha256=parent.schema_sha256
                    AND creator.exact_revision_scope_sha256=parent.exact_revision_scope_sha256
                    AND creator.exact_receipt_protocol=3
                    AND i.protocol=1 AND i.scope_sha256=parent.exact_revision_scope_sha256
                    AND r.scope_sha256=i.scope_sha256 AND member.scope_sha256=r.scope_sha256
                    AND member.provider=r.provider AND member.object_key=r.object_key
                    AND member.version_id=r.version_id AND member.bytes=r.size_bytes AND member.sha256=r.content_sha256
                    AND member.state='VERIFIED' AND member.role IN ('DATA','MEDIA')
                ORDER BY retained.relative_path COLLATE "C" LIMIT 257
                """)) {
            query.setString(1, reference.membershipId());
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var receipt = receipt(rows, reference, "");
                    var role = LanceBlobStageInventory.Member.Role.valueOf(rows.getString("origin_role"));
                    origins.add(new LegacyMemberOrigin(receipt, rows.getString("origin_fingerprint"),
                            rows.getLong("origin_version"), role));
                }
            }
        }
        if (origins.size() != expectedCount) throw invalid();
        return List.copyOf(origins);
    }

    private record Header(long rows, long dataObjects, Long dataBytes, String sealedSha256, ExactReceipt manifest,
            ExactReceipt pack, LanceBlobStageInventory inventory, LanceBlobCandidateObserveResult observation,
            int field) {}

    private static Header header(Connection c, AcceptedSourceSnapshot reference, int protocol) throws SQLException {
        return header(c, reference, protocol, true);
    }

    private static Header header(Connection c, AcceptedSourceSnapshot reference, int protocol, boolean requireAccepted)
            throws SQLException {
        requireTransaction(c);
        LanceBlobExtentProfile.sourceScope(reference);
        if (!"V2".equals(reference.namingScheme())) throw invalid();
        try (var query = c.prepareStatement("""
                SELECT p.row_count,s.data_count,s.data_bytes,s.data_sha256,b.member_count,b.inventory_bytes,
                    b.candidate_observation_bytes,b.candidate_selection_sha256,observer.invocation_id AS observer_id,
                    observer.request_sha256 AS observer_request,
                    manifest.relative_path,manifest.provider,manifest.scope_sha256,manifest.object_key,
                    manifest.version_id,manifest.size_bytes,manifest.content_sha256,
                    pack.relative_path AS pack_relative_path,pack.provider AS pack_provider,
                    pack.scope_sha256 AS pack_scope_sha256,pack.object_key AS pack_object_key,
                    pack.version_id AS pack_version_id,pack.size_bytes AS pack_size_bytes,
                    pack.content_sha256 AS pack_content_sha256
                FROM managed_source_publications p JOIN managed_source_exact_closure_intents i USING(fingerprint)
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_lance_blob_stages b USING(fingerprint)
                JOIN managed_source_prepare_invocations producer ON producer.invocation_id=b.invocation_id
                JOIN managed_source_prepare_invocations observer
                    ON observer.invocation_id=b.candidate_observer_invocation_id
                JOIN managed_source_exact_closure_receipts manifest ON manifest.fingerprint=s.fingerprint
                    AND manifest.relative_path=s.manifest_relative_path
                LEFT JOIN managed_lance_blob_stage_members slot ON slot.fingerprint=p.fingerprint
                    AND slot.role='EXTENT_PACK' AND slot.ordinal=b.member_count-1 AND slot.state='VERIFIED'
                LEFT JOIN managed_source_exact_closure_receipts pack ON pack.fingerprint=slot.fingerprint
                    AND pack.relative_path=slot.relative_path AND pack.provider=slot.provider
                    AND pack.scope_sha256=slot.scope_sha256 AND pack.object_key=slot.object_key
                    AND pack.version_id=slot.version_id AND pack.size_bytes=slot.bytes
                    AND pack.content_sha256=slot.sha256
                WHERE p.fingerprint=? AND p.state IN ('PREPARED','ACCEPTED') AND (NOT ? OR p.state='ACCEPTED')
                    AND p.catalog_name=? AND p.catalog_incarnation=?
                    AND p.catalog_revision=? AND p.tenant_id=? AND p.table_id=? AND p.generation=? AND p.dataset_uri=?
                    AND p.published_version=? AND p.manifest_relative_path=?
                    AND p.manifest_sha256=? AND p.schema_sha256=?
                    AND p.manifest_size=? AND p.naming_scheme='V2' AND p.exact_revision_scope_sha256=?
                    AND i.protocol=? AND i.scope_sha256=p.exact_revision_scope_sha256
                    AND i.base_membership IS NOT DISTINCT FROM p.inherited_membership AND p.exact_receipt_protocol=3
                    AND p.published_version-p.base_version=1 AND b.retirement_bytes IS NOT NULL
                    AND b.candidate_observation_bytes IS NOT NULL AND p.row_count>0
                    AND producer.state='DRAINED' AND producer.fingerprint=p.fingerprint
                    AND producer.execution_id=p.execution_id
                    AND s.invocation_id=b.invocation_id AND producer.response_sha256=sha256(b.retirement_bytes)
                    AND s.response_sha256=producer.response_sha256
                    AND observer.state='DRAINED' AND observer.fingerprint=p.fingerprint
                    AND observer.execution_id=p.execution_id
                    AND observer.worker_endpoint=b.candidate_observer_endpoint
                    AND observer.worker_endpoint<>producer.worker_endpoint
                    AND observer.response_sha256=sha256(b.candidate_observation_bytes)
                    AND s.candidate_observation_sha256=observer.response_sha256
                    AND NOT EXISTS (SELECT 1 FROM managed_source_prepare_invocations outstanding
                        WHERE outstanding.fingerprint=p.fingerprint AND outstanding.state<>'DRAINED')
                FOR SHARE OF p
                """)) {
            bindReference(query, reference, protocol, requireAccepted);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw invalid();
                JdbcLanceBlobRetention.requireReadable(c, reference.membershipId());
                var result = decodeHeader(row, reference);
                if (row.next()) throw invalid();
                return result;
            }
        }
    }

    private static void bindReference(java.sql.PreparedStatement query, AcceptedSourceSnapshot ref, int protocol,
            boolean requireAccepted) throws SQLException {
        int i = 1;
        query.setString(i++, ref.membershipId());
        query.setBoolean(i++, requireAccepted);
        query.setString(i++, ref.deployment().catalog());
        query.setString(i++, ref.deployment().incarnation());
        query.setLong(i++, ref.acceptedOriginRevision());
        query.setString(i++, ref.tenant());
        query.setString(i++, ref.tableId());
        query.setLong(i++, ref.generation());
        query.setString(i++, ref.datasetUri());
        query.setLong(i++, ref.version());
        query.setString(i++, ref.manifestRelativePath());
        query.setBytes(i++, ref.manifestSha256());
        query.setBytes(i++, ref.schemaSha256());
        query.setLong(i++, ref.manifestSize());
        query.setString(i++, ref.exactRevisionScopeSha256());
        query.setInt(i, protocol);
    }

    private static Header decodeHeader(ResultSet row, AcceptedSourceSnapshot reference) throws SQLException {
        try {
            byte[] rawInventory = row.getBytes("inventory_bytes");
            byte[] rawObservation = row.getBytes("candidate_observation_bytes");
            if (rawInventory == null || rawInventory.length == 0 || rawInventory.length > MAX_INVENTORY_BYTES
                    || rawObservation == null || rawObservation.length == 0
                    || rawObservation.length > MAX_OBSERVATION_BYTES) throw invalid();
            var inventory = LanceBlobStageInventory.parseFrom(rawInventory);
            var observation = LanceBlobCandidateObserveResult.parseFrom(rawObservation);
            requireInventoryIdentity(row, reference, rawInventory, inventory);
            requireObservationIdentity(row, rawObservation, inventory, observation);
            var manifest = receipt(row, reference, "");
            var retainedManifest = manifest.toMembershipReceipt(scope(reference));
            if (!manifest.uri().equals(reference.datasetUri() + "/" + reference.manifestRelativePath())
                    || retainedManifest.bytes() != reference.manifestSize()
                    || !Sha256Digests.equalSha256(retainedManifest.sha256(),
                            HEX.formatHex(reference.manifestSha256()))) {
                throw invalid();
            }
            var pack = row.getString("pack_relative_path") == null ? null : receipt(row, reference, "pack_");
            return new Header(row.getLong("row_count"), row.getLong("data_count"),
                    row.getObject("data_bytes", Long.class), row.getString("data_sha256"), manifest, pack, inventory,
                    observation, inventory.getBlobFieldIds(0));
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Malformed original accepted Blob extent evidence", malformed);
        }
    }

    private static void requireInventoryIdentity(ResultSet row, AcceptedSourceSnapshot reference,
            byte[] rawInventory, LanceBlobStageInventory inventory) throws SQLException {
        if (!Arrays.equals(rawInventory, inventory.toByteArray()) || !inventory.getUnknownFields().asMap().isEmpty()
                || inventory.getMembersCount() != row.getInt("member_count")
                || inventory.getBlobFieldIdsCount() != 1
                || inventory.getBlobFieldIds(0) < 0 || inventory.getVersion() != reference.version()
                || inventory.getRows() != row.getLong("row_count")
                || !inventory.getPublicationIntentSha256().equals(
                        ByteString.copyFrom(HEX.parseHex(reference.membershipId())))
                || !inventory.getPhysicalSchemaSha256().equals(ByteString.copyFrom(reference.schemaSha256()))
                || inventory.getSemanticSchemaSha256().size() != 32 || inventory.getInventorySha256().size() != 32) {
            throw invalid();
        }
    }

    private static void requireObservationIdentity(ResultSet row, byte[] rawObservation,
            LanceBlobStageInventory inventory, LanceBlobCandidateObserveResult observation) throws SQLException {
        if (!Arrays.equals(rawObservation, observation.toByteArray())
                || !observation.getUnknownFields().asMap().isEmpty()
                || !observation.getSdkJoined()
                || !observation.getInventorySha256().equals(inventory.getInventorySha256())
                || !observation.getPhysicalSchemaSha256().equals(inventory.getPhysicalSchemaSha256())
                || !observation.getSemanticSchemaSha256().equals(inventory.getSemanticSchemaSha256())
                || observation.getRows() != inventory.getRows() || observation.getFieldRowsCount() != 1
                || !observation.getFieldRows(0).getUnknownFields().asMap().isEmpty()
                || !observation.getFieldRows(0).hasFieldId()
                || observation.getFieldRows(0).getFieldId() != inventory.getBlobFieldIds(0)
                || observation.getSelectionSha256().size() != 32
                || !observation.getSelectionSha256().equals(
                        ByteString.copyFrom(row.getBytes("candidate_selection_sha256")))
                || !observation.hasOriginalObserver()
                || !observation.getOriginalObserver().getInvocationId().equals(row.getString("observer_id"))
                || !observation.getOriginalObserver().getRequestSha256().equals(
                        ByteString.copyFrom(row.getBytes("observer_request")))) {
            throw invalid();
        }
    }

    private static AcceptedSourceSnapshot requireCurrentBase(Connection c, SourcePublicationReservation reservation)
            throws SQLException {
        requireTransaction(c);
        var reference = reservation.baseSnapshot().orElseThrow(JdbcLanceBlobExtentParents::invalid);
        var base = reservation.base();
        if (reservation.receiptProtocol() != SourcePublicationReservation.WINNER_CHECKSUM_V3
                || !reservation.exactRevisionScopeSha256().equals(reference.exactRevisionScopeSha256())) {
            throw invalid();
        }
        try (var query = c.prepareStatement("""
                SELECT 1 FROM managed_source_heads WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=?
                    AND table_id=? AND generation=? AND dataset_uri=? AND schema_name=? AND table_name=?
                    AND visible_version=? AND revision=? AND row_count=? AND schema_sha256=?
                FOR SHARE
                """)) {
            int i = 1;
            query.setString(i++, reference.deployment().catalog());
            query.setString(i++, reference.deployment().incarnation());
            query.setString(i++, reference.tenant());
            query.setString(i++, reference.tableId());
            query.setLong(i++, reference.generation());
            query.setString(i++, reference.datasetUri());
            query.setString(i++, base.key().table().schema());
            query.setString(i++, base.key().table().table());
            query.setLong(i++, base.version());
            query.setLong(i++, base.revision());
            query.setLong(i++, base.rows());
            query.setBytes(i, base.schemaSha256());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw invalid();
            }
        }
        return reference;
    }

    private static ExactReceipt receipt(ResultSet row, AcceptedSourceSnapshot reference, String prefix)
            throws SQLException {
        return new ExactReceipt(reference.datasetUri() + "/" + row.getString(prefix + "relative_path"),
                new ExactObjectRevision(StorageType.valueOf(row.getString(prefix + "provider")),
                        row.getString(prefix + "scope_sha256"), row.getString(prefix + "object_key"),
                        row.getString(prefix + "version_id"), row.getLong(prefix + "size_bytes")),
                row.getString(prefix + "content_sha256"));
    }

    private static CatalogObjectMembership.Scope scope(AcceptedSourceSnapshot reference) {
        return new CatalogObjectMembership.Scope(reference.exactRevisionScopeSha256(), reference.datasetUri());
    }

    private static void requireTransaction(Connection c) throws SQLException {
        if (c.getAutoCommit()) throw invalid();
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Original accepted Blob extent parent evidence is unavailable or differs");
    }
}
