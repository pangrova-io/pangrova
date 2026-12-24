package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobExtentProfile;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Objects;

/** Resolve original immutable ancestor pack metadata only; no provider access or independent read grant. */
final class JdbcLanceBlobAncestorPacks {
    private static final int MAX_PAGE_BYTES = 64 * 1024;

    private JdbcLanceBlobAncestorPacks() {}

    /**
     * Exact coordinates from an already independently authenticated original directory link.
     * Row links carry the original intent; member links identify it using the unique accepted version and receipt.
     * The Native consumer must still verify the actual page digest and node reachability against the current root.
     */
    record PriorPackRange(long version, String originalIntent, String receiptSha256, long offset, int length,
            String pageSha256) {
        PriorPackRange {
            Objects.requireNonNull(originalIntent);
            if (version < 2 || (!originalIntent.isEmpty() && !Sha256Digests.isSha256Hex(originalIntent))
                    || !Sha256Digests.isSha256Hex(receiptSha256) || !Sha256Digests.isSha256Hex(pageSha256)
                    || offset < 0 || length <= 0 || length > MAX_PAGE_BYTES) {
                throw invalid();
            }
        }
    }

    /** Exact typed ancestor seal plus the link's expected range; not evidence that page IO occurred. */
    record AncestorPack(AcceptedSourceSnapshot reference, AcceptedSourceClosure closure,
            LanceReadObjectReceipt receipt, PriorPackRange range) {}

    /**
     * Private original-owner operation. Call only within the same transaction that has already validated
     * the active current Query pin and the current pack's independently authenticated directory link.
     * This function resolves the link's exact metadata; it cannot establish link reachability or issue credentials.
     */
    static AncestorPack resolve(Connection c, AcceptedSourceSnapshot current,
            JdbcLanceBlobExtentParents.ExtentParent held, PriorPackRange link) throws SQLException {
        if (c.getAutoCommit() || !held.closure().publication().equals(SourceRetentionIdentity.from(current))
                || link.version() >= current.version()) {
            throw invalid();
        }
        var currentRoot = held.closure().extentPack().root();
        if (currentRoot.getParentPackSha256().isEmpty()) throw invalid();
        var ancestor = reference(c, current, link);
        var accepted = JdbcLanceBlobExtentParents.accepted(c, ancestor).closure();
        var root = accepted.extentPack().root();
        if (!root.getSourceScopeSha256().equals(currentRoot.getSourceScopeSha256())
                || !Arrays.equals(LanceBlobExtentProfile.sourceScope(current),
                        LanceBlobExtentProfile.sourceScope(ancestor))
                || (link.version() == current.version() - 1
                        && !root.getPackSha256().equals(currentRoot.getParentPackSha256()))
                || link.offset() < root.getPackIndexBytes() || link.offset() > root.getPackBytes()
                || link.length() > root.getPackBytes() - link.offset()) {
            throw invalid();
        }
        var wire = packReceipt(ancestor, accepted.extentPack().pack());
        if (!Sha256Digests.equalSha256(Sha256Digests.sha256Hex(wire.toByteArray()), link.receiptSha256())) {
            throw invalid();
        }
        return new AncestorPack(ancestor, accepted, wire, link);
    }

    /** Existing partial unique accepted-version index; only the requested ancestor, never an ancestry scan. */
    private static AcceptedSourceSnapshot reference(Connection c, AcceptedSourceSnapshot current, PriorPackRange link)
            throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT p.fingerprint,p.manifest_relative_path,p.manifest_sha256,p.manifest_size
                FROM managed_source_publications p
                JOIN managed_source_exact_closure_intents i USING(fingerprint)
                WHERE p.catalog_name=? AND p.catalog_incarnation=? AND p.tenant_id=? AND p.table_id=?
                    AND p.published_version=? AND p.state='ACCEPTED' AND p.catalog_revision=?
                    AND p.generation=? AND p.dataset_uri=? AND p.schema_sha256=?
                    AND p.exact_revision_scope_sha256=? AND p.naming_scheme='V2'
                    AND p.exact_receipt_protocol=3 AND p.published_version-p.base_version=1
                    AND i.protocol=2 AND i.scope_sha256=p.exact_revision_scope_sha256
                    AND i.base_membership IS NOT DISTINCT FROM p.inherited_membership
                FOR SHARE OF p
                """)) {
            int i = 1;
            query.setString(i++, current.deployment().catalog());
            query.setString(i++, current.deployment().incarnation());
            query.setString(i++, current.tenant());
            query.setString(i++, current.tableId());
            query.setLong(i++, link.version());
            query.setLong(i++, current.acceptedOriginRevision());
            query.setLong(i++, current.generation());
            query.setString(i++, current.datasetUri());
            query.setBytes(i++, current.schemaSha256());
            query.setString(i, current.exactRevisionScopeSha256());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw invalid();
                String intent = row.getString("fingerprint");
                if (!link.originalIntent().isEmpty() && !link.originalIntent().equals(intent)) throw invalid();
                var result = new AcceptedSourceSnapshot(current.deployment(), current.tenant(), current.tableId(),
                        current.generation(), current.datasetUri(), link.version(),
                        row.getString("manifest_relative_path"),
                        row.getBytes("manifest_sha256"), current.schemaSha256(), row.getLong("manifest_size"), "V2",
                        intent, current.acceptedOriginRevision(), current.exactRevisionScopeSha256());
                if (row.next()) throw invalid();
                return result;
            }
        }
    }

    private static LanceReadObjectReceipt packReceipt(AcceptedSourceSnapshot reference, ExactReceipt pack) {
        return LanceReadObjectReceipt.newBuilder()
                .setRelativePath(pack.uri().substring(reference.datasetUri().length() + 1))
                .setRevision(ObjectRevisionCodec.encode(pack.revision()))
                .setContentSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.fromHex(pack.sha256()))).build();
    }

    private static IllegalStateException invalid() {
        return new IllegalStateException("Original accepted ancestor extent pack or range differs");
    }
}
