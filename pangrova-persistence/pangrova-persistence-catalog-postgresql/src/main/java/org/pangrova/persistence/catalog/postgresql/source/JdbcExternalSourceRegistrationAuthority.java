package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Optional;

/** Read-only external source ownership on the catalog authority's existing transaction. */
final class JdbcExternalSourceRegistrationAuthority {
    private static final String HEAD_KEY = "catalog_name=? AND catalog_incarnation=? AND tenant_id=? "
            + "AND schema_name=? AND table_name=?";
    private static final int EXTERNAL_PAYLOAD_PARAMETER = 11;
    private static final int EXTERNAL_ORIGIN_REVISION_PARAMETER = 12;
    private final SourceCatalogDeployment deployment;

    JdbcExternalSourceRegistrationAuthority(SourceCatalogDeployment deployment) {
        this.deployment = deployment;
    }

    void register(Connection connection, ExternalSourceRegistration registration) throws SQLException {
        if (registration.datasetUri().startsWith("oss://")) {
            throw new UnsupportedOperationException("External OSS registration requires verified original evidence");
        }
        registerScoped(connection, registration);
    }

    /** OSS is admitted only by the atomic evidence owner after bounded original-version verification. */
    void registerObserved(Connection connection, ExternalSourceRegistration registration) throws SQLException {
        registerScoped(connection, registration);
    }

    private void registerScoped(Connection connection, ExternalSourceRegistration registration) throws SQLException {
        JdbcSourceNamespace.requireCurrentExternal(connection, deployment, registration.datasetUri());
        if (lockExternalRegistrationId(connection, registration, false)) {
            throw new IllegalStateException("External registration ID has already been released");
        }
        var current = externalRegistration(connection, registration.key(), true);
        if (current != null) {
            if (!registration.sameRegistration(current)) {
                throw new IllegalStateException("External source registration replay differs");
            }
            return;
        }
        if (registration.originRevision() != deployment.revision()) {
            throw new IllegalArgumentException("External observation belongs to another deployment revision");
        }
        try (var statement = connection.prepareStatement("INSERT INTO external_source_registrations "
                + "(catalog_name,catalog_incarnation,tenant_id,schema_name,table_name,registration_id,dataset_uri,"
                + "source_version,schema_sha256,manifest_sha256,payload,origin_revision) "
                + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING")) {
            bindKey(statement, registration.key());
            statement.setString(6, registration.registrationId());
            statement.setString(7, registration.datasetUri());
            statement.setLong(8, registration.version());
            statement.setBytes(9, registration.schemaSha256());
            statement.setBytes(10, registration.manifestSha256());
            statement.setBytes(EXTERNAL_PAYLOAD_PARAMETER, registration.payload());
            statement.setLong(EXTERNAL_ORIGIN_REVISION_PARAMETER, registration.originRevision());
            statement.executeUpdate();
        }
        if (!registration.sameRegistration(externalRegistration(connection, registration.key(), true))) {
            throw new IllegalStateException("External source registration replay differs");
        }
    }

    Optional<ExternalSourceRegistration> load(Connection connection, SourceTableKey key) throws SQLException {
        var current = externalRegistration(connection, key, false);
        if (current != null) {
            JdbcSourceNamespace.requireCurrentExternal(connection, deployment, current.datasetUri());
        }
        return Optional.ofNullable(current);
    }

    /** Lock original ID first, in the same order as unregister, before evidence refers to its foreign key. */
    void requireActiveRegistration(Connection connection, ExternalSourceRegistration expected) throws SQLException {
        try (var query = connection.prepareStatement("SELECT released_at FROM external_source_registration_ids "
                + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND registration_id=? FOR SHARE")) {
            bindCatalog(query, expected.key().tenant());
            query.setString(4, expected.registrationId());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getTimestamp(1) != null) {
                    throw new IllegalStateException("External Lance registration changed before evidence admission");
                }
            }
        }
        if (!expected.sameRegistration(load(connection, expected.key()).orElse(null))) {
            throw new IllegalStateException("External Lance registration changed before evidence admission");
        }
    }

    void unregister(Connection connection, ExternalSourceRegistration expected) throws SQLException {
        if (lockExternalRegistrationId(connection, expected, true)) return;
        var current = externalRegistration(connection, expected.key(), true);
        if (current == null || !expected.sameRegistration(current)) {
            throw new IllegalStateException("External source registration changed");
        }
        try (var statement = connection.prepareStatement(
                "DELETE FROM external_source_registrations WHERE " + HEAD_KEY + " AND registration_id=?")) {
            bindKey(statement, expected.key());
            statement.setString(6, expected.registrationId());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("External registration disappeared");
            }
        }
        try (var statement = connection.prepareStatement("UPDATE external_source_registration_ids "
                + "SET released_at=CURRENT_TIMESTAMP WHERE catalog_name=? AND catalog_incarnation=? "
                + "AND tenant_id=? AND registration_id=? AND released_at IS NULL")) {
            bindCatalog(statement, expected.key().tenant());
            statement.setString(4, expected.registrationId());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("External registration ID disappeared");
            }
        }
    }

    private boolean lockExternalRegistrationId(Connection connection, ExternalSourceRegistration expected,
            boolean release) throws SQLException {
        String released = release ? "CURRENT_TIMESTAMP" : "NULL";
        try (var statement = connection.prepareStatement("INSERT INTO external_source_registration_ids "
                + "(catalog_name,catalog_incarnation,tenant_id,registration_id,schema_name,table_name,released_at) "
                + "VALUES (?,?,?,?,?,?," + released + ") ON CONFLICT DO NOTHING")) {
            bindCatalog(statement, expected.key().tenant());
            statement.setString(4, expected.registrationId());
            statement.setString(5, expected.key().table().schema());
            statement.setString(6, expected.key().table().table());
            statement.executeUpdate();
        }
        try (var statement = connection.prepareStatement("SELECT schema_name,table_name,released_at "
                + "FROM external_source_registration_ids WHERE catalog_name=? AND catalog_incarnation=? "
                + "AND tenant_id=? AND registration_id=? FOR UPDATE")) {
            bindCatalog(statement, expected.key().tenant());
            statement.setString(4, expected.registrationId());
            try (var result = statement.executeQuery()) {
                if (!result.next() || !expected.key().table().schema().equals(result.getString("schema_name"))
                        || !expected.key().table().table().equals(result.getString("table_name"))) {
                    throw new IllegalStateException("External registration ID belongs to another table");
                }
                return result.getTimestamp("released_at") != null;
            }
        }
    }

    private ExternalSourceRegistration externalRegistration(Connection connection, SourceTableKey key, boolean update)
            throws SQLException {
        try (var statement = connection.prepareStatement("SELECT * FROM external_source_registrations WHERE "
                + HEAD_KEY + (update ? " FOR UPDATE" : " FOR SHARE"))) {
            bindKey(statement, key);
            try (var result = statement.executeQuery()) {
                if (!result.next()) return null;
                return new ExternalSourceRegistration(key, result.getString("registration_id"),
                        result.getString("dataset_uri"), result.getLong("source_version"),
                        result.getBytes("schema_sha256"), result.getBytes("manifest_sha256"),
                        result.getBytes("payload"), result.getLong("origin_revision"));
            }
        }
    }

    private void bindCatalog(PreparedStatement statement, String tenant) throws SQLException {
        statement.setString(1, deployment.catalog());
        statement.setString(2, deployment.incarnation());
        statement.setString(3, tenant);
    }

    private void bindKey(PreparedStatement statement, SourceTableKey key) throws SQLException {
        bindCatalog(statement, key.tenant());
        statement.setString(4, key.table().schema());
        statement.setString(5, key.table().table());
    }
}
