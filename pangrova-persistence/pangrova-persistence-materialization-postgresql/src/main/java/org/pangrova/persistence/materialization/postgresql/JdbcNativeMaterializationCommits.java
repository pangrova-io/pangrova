package org.pangrova.persistence.materialization.postgresql;

import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;

import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

/** Reads receipts captured atomically by the original Native publication. Does not mutate or synthesize one. */
public final class JdbcNativeMaterializationCommits implements NativeMaterializationCommits {
    private final DataSource dataSource;

    public JdbcNativeMaterializationCommits(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public Optional<Capture> capture(String anchor) {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT tenant_id, catalog_name, table_name, commit_fingerprint, manifest_sha256, committed_at "
                        + "FROM materialization.native_commit_capture WHERE query_id=?")) {
            statement.setString(1, anchor);
            try (var row = statement.executeQuery()) {
                if (!row.next()) return Optional.empty();
                return Optional.of(new Capture(row.getString("tenant_id"), row.getString("catalog_name"),
                        row.getString("table_name"), row.getString("commit_fingerprint"),
                        HexFormat.of().formatHex(row.getBytes("manifest_sha256")),
                        row.getObject("committed_at", OffsetDateTime.class).toInstant()));
            }
        } catch (SQLException failure) {
            throw MaterializationException.repositoryFailure("native commit capture lookup failed", failure);
        }
    }

    @Override
    public Optional<String> journalState(String anchor) {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement(
                "SELECT state FROM write_commit_journal WHERE query_id=?")) {
            statement.setString(1, anchor);
            try (var row = statement.executeQuery()) {
                return row.next() ? Optional.of(row.getString("state")) : Optional.empty();
            }
        } catch (SQLException failure) {
            throw MaterializationException.repositoryFailure("write journal lookup failed", failure);
        }
    }
}
