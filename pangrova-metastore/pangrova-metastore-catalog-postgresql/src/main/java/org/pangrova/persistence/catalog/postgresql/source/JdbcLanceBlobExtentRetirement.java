package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.protocol.catalog.LanceBlobRetention.Claim;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.catalog.LanceBlobRetention.Member;
import org.pangrova.protocol.v2.LanceBlobStageInventory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

/** Original bounded proof for one aborted extent pack, not accepted ancestry deletion. */
final class JdbcLanceBlobExtentRetirement {
    private JdbcLanceBlobExtentRetirement() {}

    /** Require the original accepted head; never route a typed closure through the legacy member reader. */
    static void requireHead(Connection c, AcceptedSourceSnapshot current) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT protocol FROM managed_source_exact_closure_intents
                WHERE fingerprint=? FOR SHARE
                """)) {
            query.setString(1, current.membershipId());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw invalid();
                int protocol = row.getInt(1);
                if (protocol == 2) {
                    JdbcLanceBlobExtentParents.accepted(c, current);
                } else if (protocol == 1) {
                    JdbcLanceBlobStages.acceptedField(c, current);
                    JdbcSourceExactClosures.accepted(c, current).orElseThrow(JdbcLanceBlobExtentRetirement::invalid);
                } else {
                    throw invalid();
                }
            }
        }
    }

    /** Called under original maintenance and exact version custody locks, after the durable roster selection. */
    static void requireOriginal(Connection c, AcceptedSourceSnapshot current, Claim claim) throws SQLException {
        if (claim.members().size() != 1) throw invalid();
        var member = claim.members().get(0);
        try (var query = c.prepareStatement("""
                SELECT p.fingerprint,p.published_version,stage.inventory_bytes,stage.candidate_observation_bytes,
                    stage.candidate_selection_sha256,stage.candidate_observer_invocation_id,
                    observer.request_sha256 AS observer_request_sha256,
                    pack.provider,pack.scope_sha256,pack.object_key,pack.version_id,pack.bytes,pack.sha256
                FROM managed_source_publications p JOIN managed_lance_blob_stages stage USING(fingerprint)
                JOIN managed_lance_blob_stage_members pack USING(fingerprint)
                JOIN managed_source_prepare_invocations observer
                    ON observer.invocation_id=stage.candidate_observer_invocation_id
                WHERE p.fingerprint=? AND p.state='ABORTED'
                    AND p.catalog_name=? AND p.catalog_incarnation=? AND p.catalog_revision=?
                    AND p.tenant_id=? AND p.table_id=? AND p.generation=? AND p.dataset_uri=?
                    AND p.exact_revision_scope_sha256=? AND p.schema_sha256=?
                    AND pack.role='EXTENT_PACK' AND managed_lance_blob_aborted_extent_pack_proof(p.fingerprint)
                FOR SHARE OF p
                """)) {
            int i = 1;
            query.setString(i++, claim.fingerprint());
            query.setString(i++, current.deployment().catalog());
            query.setString(i++, current.deployment().incarnation());
            query.setLong(i++, current.deployment().revision());
            query.setString(i++, current.tenant());
            query.setString(i++, current.tableId());
            query.setLong(i++, current.generation());
            query.setString(i++, current.datasetUri());
            query.setString(i++, current.exactRevisionScopeSha256());
            query.setBytes(i, current.schemaSha256());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw invalid();
                var inventory = LanceBlobExtentStageSeal.storedInventory(row.getBytes("inventory_bytes"));
                var root = inventory.getProducerExtentRoot();
                var pack = inventory.getMembers(inventory.getMembersCount() - 1);
                final LanceBlobCandidateObserveResult observed;
                try {
                    observed = LanceBlobCandidateObserveResult.parseFrom(row.getBytes("candidate_observation_bytes"));
                } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                    throw invalid();
                }
                var exact = new ExactObjectRevision(StorageType.valueOf(row.getString("provider")),
                        row.getString("scope_sha256"), row.getString("object_key"), row.getString("version_id"),
                        row.getLong("bytes"));
                requireExactPack(current, claim, member, inventory, root, pack, exact, row);
                requireObservation(inventory, root, observed, row);
            }
        }
    }

    private static void requireExactPack(AcceptedSourceSnapshot current, Claim claim, Member member,
            LanceBlobStageInventory inventory, LanceBlobExtentRoot root, LanceBlobStageInventory.Member pack,
            ExactObjectRevision exact, ResultSet row) throws SQLException {
        var sourceScope = ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(current));
        if (!member.revision().equals(exact) || !member.sha256().equals(row.getString("sha256"))
                || !inventory.hasProducerExtentRoot()
                || pack.getRole() != LanceBlobStageInventory.Member.Role.EXTENT_PACK
                || !root.getSourceScopeSha256().equals(sourceScope)
                || !root.getPublicationIntentSha256().equals(ByteString.fromHex(claim.fingerprint()))
                || root.getVersion() != row.getLong("published_version")
                || !pack.getRelativePath().equals(member.path()) || pack.getSizeBytes() != root.getPackBytes()
                || pack.getSizeBytes() != member.revision().sizeBytes()
                || !root.getPackSha256().equals(ByteString.fromHex(member.sha256()))
                || !pack.getSha256().equals(root.getPackSha256())) {
            throw invalid();
        }
    }

    private static void requireObservation(LanceBlobStageInventory inventory, LanceBlobExtentRoot root,
            LanceBlobCandidateObserveResult observed, ResultSet row) throws SQLException {
        if (!observed.getSdkJoined() || observed.getClosureProfileValue() != 2
                || !observed.getInventorySha256().equals(inventory.getInventorySha256())
                || !observed.getSelectionSha256().equals(ByteString.copyFrom(
                        row.getBytes("candidate_selection_sha256")))
                || !observed.hasOriginalObserver()
                || !observed.getOriginalObserver().getInvocationId().equals(
                        row.getString("candidate_observer_invocation_id"))
                || !observed.getOriginalObserver().getRequestSha256().equals(ByteString.copyFrom(
                        row.getBytes("observer_request_sha256")))
                || observed.getRows() != root.getRows()
                || !observed.getPhysicalSchemaSha256().equals(inventory.getPhysicalSchemaSha256())
                || !observed.getSemanticSchemaSha256().equals(inventory.getSemanticSchemaSha256())
                || observed.getFieldRowsCount() != 1
                || observed.getFieldRows(0).getFieldId() != root.getBlobFieldId()
                || !observed.getFieldRows(0).hasExtentRoot()
                || !observed.getFieldRows(0).getExtentRoot().equals(root)) {
            throw invalid();
        }
    }

    private static SecurityException invalid() {
        return new SecurityException("Aborted extent pack lacks its exact original unreferenced receipt");
    }
}
