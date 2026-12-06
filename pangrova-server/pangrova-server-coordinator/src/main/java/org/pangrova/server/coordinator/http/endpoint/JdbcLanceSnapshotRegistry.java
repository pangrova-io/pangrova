package org.pangrova.server.coordinator.http.endpoint;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import javax.sql.DataSource;

import org.pangrova.common.api.annotation.Internal;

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
    public void register(RegisteredSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        try (Connection connection = dataSource.getConnection();
             var sql = connection.prepareStatement(
                     "INSERT INTO lance_snapshot_registrations "
                     + "(dataset_uri, version, manifest_path, manifest_sha256, schema_sha256, registered_at) "
                     + "VALUES (?, ?, ?, ?, ?, to_timestamp(?)) ON CONFLICT DO NOTHING")) {
            sql.setString(1, snapshot.datasetUri());
            sql.setLong(2, snapshot.version());
            sql.setString(3, snapshot.manifestPath());
            sql.setString(4, snapshot.manifestSha256());
            sql.setString(5, snapshot.schemaSha256());
            sql.setDouble(6, snapshot.registeredAtMs() / 1000.0);
            sql.executeUpdate();
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to register Lance snapshot", failure);
        }
    }

    @Override
    public List<RegisteredSnapshot> listByDataset(String datasetUri) {
        Objects.requireNonNull(datasetUri, "datasetUri");
        List<RegisteredSnapshot> results = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             var sql = connection.prepareStatement(
                     "SELECT dataset_uri, version, manifest_path, manifest_sha256, schema_sha256, "
                     + "extract(epoch from registered_at)*1000 AS registered_at_ms "
                     + "FROM lance_snapshot_registrations WHERE dataset_uri=? ORDER BY version")) {
            sql.setString(1, datasetUri);
            try (ResultSet rows = sql.executeQuery()) {
                while (rows.next()) {
                    results.add(new RegisteredSnapshot(
                            rows.getString("dataset_uri"),
                            rows.getLong("version"),
                            rows.getString("manifest_path"),
                            rows.getString("manifest_sha256"),
                            rows.getString("schema_sha256"),
                            (long) rows.getDouble("registered_at_ms")));
                }
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to list Lance snapshots", failure);
        }
        return List.copyOf(results);
    }
}
