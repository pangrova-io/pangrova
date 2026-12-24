package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobMemberProofVerifier;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/** Private selected proof lookup. Caller must already hold the original accepted-source read authority. */
final class JdbcLanceBlobExtentSelectedMembers {
    private JdbcLanceBlobExtentSelectedMembers() {}

    static List<LanceReadObjectReceipt> selected(Connection c, AcceptedSourceSnapshot reference,
            List<LanceBlobMemberProof> supplied) throws SQLException {
        var parent = JdbcLanceBlobExtentParents.accepted(c, reference);
        var proofs = List.copyOf(supplied);
        var actual = lookup(c, reference, parent, proofs);
        var result = new ArrayList<LanceReadObjectReceipt>(proofs.size());
        for (int i = 0; i < proofs.size(); i++) {
            result.add(LanceBlobMemberProofVerifier.requireExact(reference, parent.closure().extentPack().root(),
                    proofs.get(i), actual.get(i)));
        }
        return List.copyOf(result);
    }

    // Private original owner lookup: caller must use the exact typed proof verifier before exposing receipts.
    // A parent may be supplied only inside the same held transaction that rehydrated it.
    static List<ExactReceipt> lookup(Connection c, AcceptedSourceSnapshot reference,
            JdbcLanceBlobExtentParents.ExtentParent parent, List<LanceBlobMemberProof> supplied) throws SQLException {
        if (c.getAutoCommit() || !parent.closure().publication().equals(
                org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(reference))) {
            throw invalid();
        }
        var proofs = List.copyOf(supplied);
        if (proofs.size() > AcceptedSourceClosure.Lookup.MAX_SELECTED_MEMBERS) throw invalid();
        var paths = new String[proofs.size()];
        var creators = new String[proofs.size()];
        for (int i = 0; i < proofs.size(); i++) {
            var proof = proofs.get(i);
            LanceBlobMemberProofVerifier.requireShape(reference, proof);
            paths[i] = proof.getRelativePath();
            if (i > 0 && paths[i - 1].compareTo(paths[i]) >= 0) throw invalid();
            creators[i] = HexFormat.of().formatHex(proof.getCreatedIntentSha256().toByteArray());
        }
        // Read the same retained typed source even for an empty selection, not legacy absent fallback.
        var root = parent.closure().extentPack().root();
        if (proofs.size() > root.getDataObjects()) throw invalid();
        if (proofs.isEmpty()) return List.of();

        var results = new ArrayList<ExactReceipt>(proofs.size());
        var creatorArray = c.createArrayOf("text", creators);
        var pathArray = c.createArrayOf("text", paths);
        try {
            try (var query = c.prepareStatement("""
                    SELECT wanted.ordinality,creator.published_version,slot.role,r.*
                    FROM unnest(?::text[],?::text[]) WITH ORDINALITY AS wanted(fingerprint,path,ordinality)
                    JOIN managed_source_exact_closure_receipts r
                        ON r.fingerprint=wanted.fingerprint AND r.relative_path=wanted.path
                    JOIN managed_source_publications creator ON creator.fingerprint=r.fingerprint
                    JOIN managed_source_exact_closure_intents intent ON intent.fingerprint=creator.fingerprint
                    JOIN managed_source_exact_closure_seals seal ON seal.fingerprint=creator.fingerprint
                    JOIN managed_lance_blob_stage_members slot
                        ON slot.fingerprint=r.fingerprint AND slot.relative_path=r.relative_path
                    WHERE creator.state='ACCEPTED' AND creator.catalog_name=? AND creator.catalog_incarnation=?
                        AND creator.catalog_revision=? AND creator.tenant_id=? AND creator.table_id=?
                        AND creator.generation=? AND creator.dataset_uri=? AND creator.schema_sha256=?
                        AND creator.exact_revision_scope_sha256=? AND creator.naming_scheme='V2'
                        AND creator.exact_receipt_protocol=3 AND creator.published_version-creator.base_version=1
                        AND creator.published_version<=? AND intent.protocol IN (1,2)
                        AND intent.scope_sha256=creator.exact_revision_scope_sha256
                        AND intent.base_membership IS NOT DISTINCT FROM creator.inherited_membership
                        AND r.scope_sha256=intent.scope_sha256 AND slot.scope_sha256=r.scope_sha256
                        AND slot.provider=r.provider AND slot.object_key=r.object_key
                        AND slot.version_id=r.version_id AND slot.bytes=r.size_bytes AND slot.sha256=r.content_sha256
                        AND slot.state='VERIFIED' AND slot.role IN ('DATA','MEDIA')
                    ORDER BY wanted.ordinality
                    """)) {
                query.setArray(1, creatorArray);
                query.setArray(2, pathArray);
                bindScope(query, reference);
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        int index = results.size();
                        if (index >= proofs.size() || rows.getLong("ordinality") != index + 1L) throw invalid();
                        var proof = proofs.get(index);
                        if (rows.getLong("published_version") != proof.getCreatedVersion()
                                || !rows.getString("role").equals(proof.getRole() == 3 ? "DATA" : "MEDIA")) {
                            throw invalid();
                        }
                        var receipt = new ExactReceipt(reference.datasetUri() + "/" + rows.getString("relative_path"),
                                new ExactObjectRevision(StorageType.valueOf(rows.getString("provider")),
                                        rows.getString("scope_sha256"), rows.getString("object_key"),
                                        rows.getString("version_id"), rows.getLong("size_bytes")),
                                rows.getString("content_sha256"));
                        results.add(receipt);
                    }
                }
            }
        } finally {
            creatorArray.free();
            pathArray.free();
        }
        if (results.size() != proofs.size()) throw invalid();
        return List.copyOf(results);
    }

    private static void bindScope(java.sql.PreparedStatement query, AcceptedSourceSnapshot reference)
            throws SQLException {
        int i = 3;
        query.setString(i++, reference.deployment().catalog());
        query.setString(i++, reference.deployment().incarnation());
        query.setLong(i++, reference.acceptedOriginRevision());
        query.setString(i++, reference.tenant());
        query.setString(i++, reference.tableId());
        query.setLong(i++, reference.generation());
        query.setString(i++, reference.datasetUri());
        query.setBytes(i++, reference.schemaSha256());
        query.setString(i++, reference.exactRevisionScopeSha256());
        query.setLong(i, reference.version());
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Original selected Blob extent members are unavailable or differ");
    }
}
