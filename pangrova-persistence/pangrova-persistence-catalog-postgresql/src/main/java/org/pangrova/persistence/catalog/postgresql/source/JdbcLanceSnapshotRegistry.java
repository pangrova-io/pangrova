package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.catalog.api.exception.LanceSnapshotConflictException;
import org.pangrova.persistence.catalog.api.source.LanceSnapshotRegistry;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;

/**
 * JDBC-backed external Lance snapshot registration store.
 *
 * <p>Persists snapshot registrations in the {@code lance_snapshot_registrations}
 * table. Registrations are append-only; the database trigger enforces immutability.</p>
 */
@Internal
public final class JdbcLanceSnapshotRegistry implements LanceSnapshotRegistry {

    private final DataSource dataSource;

    public JdbcLanceSnapshotRegistry(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public RegisteredSnapshot register(RegisteredSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        try (Connection connection = dataSource.getConnection()) {
            try (var insert = connection.prepareStatement(
                    "INSERT INTO lance_snapshot_registrations "
                    + "(dataset_uri, version, manifest_path, manifest_sha256, schema_sha256, registered_at) "
                    + "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (dataset_uri, version) DO NOTHING")) {
                insert.setString(1, snapshot.datasetUri());
                insert.setLong(2, snapshot.version());
                insert.setString(3, snapshot.manifestPath());
                insert.setString(4, snapshot.manifestSha256());
                insert.setString(5, snapshot.schemaSha256());
                insert.setTimestamp(6, new java.sql.Timestamp(snapshot.registeredAtMs()));
                if (insert.executeUpdate() == 1) {
                    return snapshot;
                }
            }
            var existing = findByVersion(connection, snapshot.datasetUri(), snapshot.version())
                    .orElseThrow(() -> new IllegalStateException("Registered Lance snapshot disappeared: "
                            + snapshot.datasetUri() + "@" + snapshot.version()));
            if (!existing.manifestPath().equals(snapshot.manifestPath())
                    || !Sha256Digests.equalSha256(existing.manifestSha256(), snapshot.manifestSha256())
                    || !Sha256Digests.equalSha256(existing.schemaSha256(), snapshot.schemaSha256())) {
                throw new LanceSnapshotConflictException("Lance snapshot " + snapshot.datasetUri()
                        + "@" + snapshot.version() + " is already registered with different content");
            }
            return existing;
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to register Lance snapshot", failure);
        }
    }

    @Override
    public Optional<RegisteredSnapshot> find(String datasetUri, long version) {
        Objects.requireNonNull(datasetUri, "datasetUri");
        try (Connection connection = dataSource.getConnection()) {
            return findByVersion(connection, datasetUri, version);
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to find Lance snapshot", failure);
        }
    }

    private static Optional<RegisteredSnapshot> findByVersion(Connection connection, String datasetUri, long version)
            throws SQLException {
        try (var select = connection.prepareStatement(
                "SELECT dataset_uri, version, manifest_path, manifest_sha256, schema_sha256, "
                + "registered_at "
                + "FROM lance_snapshot_registrations WHERE dataset_uri=? AND version=?")) {
            select.setString(1, datasetUri);
            select.setLong(2, version);
            try (ResultSet rows = select.executeQuery()) {
                return rows.next() ? Optional.of(readSnapshot(rows)) : Optional.empty();
            }
        }
    }

    @Override
    public List<RegisteredSnapshot> listByDataset(String datasetUri) {
        Objects.requireNonNull(datasetUri, "datasetUri");
        List<RegisteredSnapshot> results = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             var sql = connection.prepareStatement(
                     "SELECT dataset_uri, version, manifest_path, manifest_sha256, schema_sha256, "
                     + "registered_at "
                     + "FROM lance_snapshot_registrations WHERE dataset_uri=? ORDER BY version")) {
            sql.setString(1, datasetUri);
            try (ResultSet rows = sql.executeQuery()) {
                while (rows.next()) {
                    results.add(readSnapshot(rows));
                }
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to list Lance snapshots", failure);
        }
        return List.copyOf(results);
    }

    private static RegisteredSnapshot readSnapshot(ResultSet rows) throws SQLException {
        return new RegisteredSnapshot(rows.getString("dataset_uri"), rows.getLong("version"),
                rows.getString("manifest_path"), rows.getString("manifest_sha256"),
                rows.getString("schema_sha256"), rows.getTimestamp("registered_at").getTime());
    }
}
