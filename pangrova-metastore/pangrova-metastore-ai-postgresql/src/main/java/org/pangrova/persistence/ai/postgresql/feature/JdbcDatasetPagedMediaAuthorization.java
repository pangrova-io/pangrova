package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration.AuthorityCheck;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;

import java.sql.Connection;
import java.sql.SQLException;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;

/** Current Stage check progress for the original Dataset owner, separate from immutable physical proof. */
final class JdbcDatasetPagedMediaAuthorization {
    private JdbcDatasetPagedMediaAuthorization() {}

    static void lock(Connection connection) throws SQLException {
        AuthorizationTransactionGate.lockPublication(connection);
    }

    static AuthorityCheck begin(Connection connection, Key key, String subject) throws SQLException {
        Sha256Digests.requireSha256(subject, "paged media authority subject");
        long revision = revision(connection);
        var old = find(connection, key);
        if (old == null || old.revision() != revision || !old.subjectSha256().equals(subject)) {
            mark(connection, "pangrova.paged_media_authority_begin", revision + ":" + subject);
            try (var update = connection.prepareStatement("""
                    UPDATE training_dataset_lifecycle SET media_authority_revision=?,media_authority_subject_sha256=?,
                        media_authority_generation=media_authority_generation+1,media_authority_checked_pages=0
                    """ + WHERE_KEY + " AND state IN ('PUBLISHING','PUBLISHED')")) {
                update.setLong(1, revision);
                update.setString(2, subject);
                bindKey(update, key, 3);
                one(update, "capture current original paged media authorization");
            }
        }
        return java.util.Objects.requireNonNull(find(connection, key));
    }

    static AuthorityCheck require(Connection connection, Key key, AuthorityCheck expected) throws SQLException {
        var current = find(connection, key);
        if (expected == null || current == null || current.revision() != revision(connection)
                || expected.revision() != current.revision() || expected.generation() != current.generation()
                || !expected.subjectSha256().equals(current.subjectSha256())) {
            throw new IllegalStateException("Original Stage authorization changed; resume bounded metadata checks");
        }
        return current;
    }

    static AuthorityCheck record(Connection connection, Key key, AuthorityCheck expected, int ordinal)
            throws SQLException {
        var current = require(connection, key, expected);
        if (ordinal < 0 || ordinal > current.checkedPages() || ordinal >= current.provedPages()) {
            throw new IllegalStateException("Current Stage check does not belong to the next original proved page");
        }
        if (ordinal < current.checkedPages()) {
            try (var query = connection.prepareStatement("""
                    SELECT 1 FROM training_dataset_external_media_pages
                    """ + WHERE_KEY + " AND ordinal=? AND authorization_revision=?"
                        + " AND authorization_subject_sha256=? AND authorization_generation=?")) {
                int i = bindKey(query, key, 1);
                query.setInt(i++, ordinal);
                query.setLong(i++, current.revision());
                query.setString(i++, current.subjectSha256());
                query.setLong(i, current.generation());
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) throw new IllegalStateException("Current Stage check differs from its receipt");
                }
            }
            return current;
        }
        mark(connection, "pangrova.paged_media_authority_ack",
                current.revision() + ":" + current.subjectSha256() + ":" + current.generation() + ":" + ordinal);
        try (var update = connection.prepareStatement("""
                UPDATE training_dataset_external_media_pages SET authorization_revision=?,
                    authorization_subject_sha256=?,authorization_generation=?
                """ + WHERE_KEY + " AND ordinal=? AND members IS NOT NULL")) {
            update.setLong(1, current.revision());
            update.setString(2, current.subjectSha256());
            update.setLong(3, current.generation());
            update.setInt(bindKey(update, key, 4), ordinal);
            one(update, "record current original Stage check");
        }
        return java.util.Objects.requireNonNull(find(connection, key));
    }

    static void requireSeal(Connection connection, Key key, AuthorityCheck expected) throws SQLException {
        var current = require(connection, key, expected);
        if (current.checkedPages() != current.provedPages()) {
            throw new IllegalStateException("Paged Dataset has incomplete current Stage authorization coverage");
        }
        mark(connection, "pangrova.paged_media_authority_subject", current.subjectSha256());
    }

    private static void mark(Connection connection, String name, String value) throws SQLException {
        try (var query = connection.prepareStatement("SELECT set_config(?,?,TRUE)")) {
            query.setString(1, name);
            query.setString(2, value);
            query.execute();
        }
    }

    private static AuthorityCheck find(Connection connection, Key key) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT media_authority_revision,media_authority_subject_sha256,media_authority_generation,
                    media_authority_checked_pages,media_proved_pages FROM training_dataset_lifecycle
                """ + WHERE_KEY)) {
            bindKey(query, key, 1);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original paged media owner is unavailable");
                long revision = rows.getLong(1);
                if (rows.wasNull()) return null;
                return new AuthorityCheck(revision, rows.getString(2), rows.getLong(3), rows.getInt(4), rows.getInt(5));
            }
        }
    }

    private static long revision(Connection connection) throws SQLException {
        try (var query = connection.createStatement();
                var row = query.executeQuery("SELECT revision FROM pangrova_authorization_revision WHERE singleton")) {
            if (!row.next()) throw new IllegalStateException("Original publication authorization revision is missing");
            return row.getLong(1);
        }
    }
}
