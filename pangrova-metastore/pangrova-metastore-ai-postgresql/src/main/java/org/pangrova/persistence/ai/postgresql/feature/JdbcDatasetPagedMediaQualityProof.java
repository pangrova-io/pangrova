package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration.AuthorityCheck;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration.ProofPage;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.crypto.Sha256Digests;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;

/** Exact metadata projection of independently verified slices, behind the original Dataset owner. */
final class JdbcDatasetPagedMediaQualityProof {
    private JdbcDatasetPagedMediaQualityProof() {}

    static int provedPages(Connection connection, Key key) throws SQLException {
        return progress(connection, key).pages();
    }

    static int record(Connection connection, Key key, AuthorityCheck authority,
            ProofPage page, Map<String, String> observed) throws SQLException {
        var verified = Map.copyOf(observed);
        int ordinal = page.declaration().ordinal();
        String pageDigest = DatasetPagedMediaQualityDeclaration.slicePageSha256(page, verified);
        var old = progress(connection, key);
        if (ordinal < old.pages()) {
            requireReplay(connection, key, ordinal, pageDigest, verified);
            return old.pages();
        }
        if (ordinal != old.pages()) {
            throw new IllegalStateException("Quality verification must follow the original page order");
        }
        try (var mark = connection.prepareStatement(
                "SELECT set_config('pangrova.paged_quality_digest_owner',?,TRUE)")) {
            mark.setString(1, authority.generation() + ":" + ordinal);
            mark.execute();
        }
        var assignments = new HashMap<String, DatasetPagedMediaQualityDeclaration.Assignment>();
        page.declaration().quality().assignments().forEach(
                assignment -> assignments.put(assignment.memberId(), assignment));
        try (var member = connection.prepareStatement("""
                INSERT INTO training_dataset_paged_quality_members
                    (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,member_id,group_id,split,
                     object_sha256,slice_start,slice_end,slice_sha256)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                """)) {
            for (var retained : page.retained().members()) {
                var assignment = assignments.get(retained.memberId());
                int i = bindKey(member, key, 1);
                member.setInt(i++, ordinal);
                member.setString(i++, retained.memberId());
                member.setString(i++, assignment.groupId());
                member.setString(i++, assignment.split());
                member.setString(i++, retained.objectSha256());
                member.setLong(i++, retained.offset());
                member.setLong(i++, Math.addExact(retained.offset(), retained.length()));
                member.setString(i, verified.get(retained.memberId()));
                one(member, "record original exact quality slice");
            }
        }
        String chain = DatasetPagedMediaQualityDeclaration.sliceChainSha256(old.chain(), pageDigest);
        try (var update = connection.prepareStatement("""
                UPDATE training_dataset_external_media_pages
                SET quality_slice_page_sha256=?,quality_slice_chain_sha256=?
                """ + WHERE_KEY + " AND ordinal=? AND members IS NOT NULL")) {
            update.setString(1, pageDigest);
            update.setString(2, chain);
            update.setInt(bindKey(update, key, 3), ordinal);
            one(update, "commit original exact quality page evidence");
        }
        var current = progress(connection, key);
        if (current.pages() != ordinal + 1 || !Sha256Digests.equalSha256(chain, current.chain())) {
            throw new IllegalStateException("Original quality proof lost its immutable progress");
        }
        return current.pages();
    }

    static boolean advanceScan(Connection connection, Key key) throws SQLException {
        try (var update = connection.prepareStatement("""
                UPDATE training_dataset_lifecycle
                SET media_quality_scanned_members=media_quality_scanned_members+1
                """ + WHERE_KEY + " AND NOT media_quality_scan_complete RETURNING media_quality_scan_complete")) {
            bindKey(update, key, 1);
            try (var rows = update.executeQuery()) {
                return !rows.next() || rows.getBoolean(1);
            }
        }
    }

    private static void requireReplay(Connection connection, Key key, int ordinal, String digest,
            Map<String, String> values)
            throws SQLException {
        try (var query = connection.prepareStatement("SELECT quality_slice_page_sha256 FROM "
                + "training_dataset_external_media_pages" + WHERE_KEY + " AND ordinal=?")) {
            query.setInt(bindKey(query, key, 1), ordinal);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !Sha256Digests.equalSha256(digest, rows.getString(1))) {
                    throw new IllegalStateException("Original quality slice page cannot change on replay");
                }
            }
        }
        var stored = new HashMap<String, String>();
        try (var query = connection.prepareStatement("SELECT member_id,slice_sha256 FROM "
                + "training_dataset_paged_quality_members" + WHERE_KEY + " AND ordinal=?")) {
            query.setInt(bindKey(query, key, 1), ordinal);
            try (var rows = query.executeQuery()) {
                while (rows.next()) stored.put(rows.getString(1), rows.getString(2));
            }
        }
        if (!stored.equals(values)) throw new IllegalStateException("Original verified quality slice roster changed");
    }

    private record Progress(int pages, String chain) {}

    private static Progress progress(Connection connection, Key key) throws SQLException {
        try (var query = connection.prepareStatement(
                "SELECT media_quality_proved_pages,media_quality_slice_chain_sha256 "
                + "FROM training_dataset_lifecycle" + WHERE_KEY)) {
            bindKey(query, key, 1);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original paged quality progress is unavailable");
                return new Progress(rows.getInt(1), rows.getString(2));
            }
        }
    }
}
