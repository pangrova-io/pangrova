package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableState;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/** Metadata-only version-zero schema mutation under the shared source head transaction. */
final class JdbcUnpublishedSourceDefinition {
    private static final int EXPECTED_REVISION_PARAMETER = 11;

    private JdbcUnpublishedSourceDefinition() {}

    static void requireTransition(SourceTableState expected, SourceTableState next) {
        if (expected.version() != 0 || next.version() != 0 || expected.rows() != 0 || next.rows() != 0
                || !expected.key().equals(next.key()) || !expected.tableId().equals(next.tableId())
                || !expected.datasetUri().equals(next.datasetUri()) || expected.generation() != next.generation()
                || next.revision() != Math.addExact(expected.revision(), 1)) {
            throw new IllegalArgumentException("Schema evolution requires the exact empty source generation");
        }
    }

    static void replace(Connection connection, SourceCatalogDeployment deployment, SourceTableState expected,
            SourceTableState next) throws SQLException {
        // Called after the current exact head has been locked. A prepared or accepted publication owns
        // this schema. Abort tombstones do not own visibility and remain independently retained.
        try (var statement = connection.prepareStatement("SELECT 1 FROM managed_source_publications "
                + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND table_id=? "
                + "AND generation=? AND state<>'ABORTED' LIMIT 1")) {
            bindCatalog(statement, 1, deployment, expected);
            statement.setString(4, expected.tableId());
            statement.setLong(5, expected.generation());
            try (var result = statement.executeQuery()) {
                if (result.next()) {
                    throw new IllegalStateException("Source schema has an unresolved or accepted write");
                }
            }
        }
        try (var statement = connection.prepareStatement("UPDATE managed_source_heads "
                + "SET revision=?,schema_sha256=?,payload=? "
                + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND schema_name=? "
                + "AND table_name=? AND table_id=? AND generation=? AND visible_version=0 AND revision=?")) {
            statement.setLong(1, next.revision());
            statement.setBytes(2, next.schemaSha256());
            statement.setBytes(3, next.payload());
            bindCatalog(statement, 4, deployment, next);
            statement.setString(7, next.key().table().schema());
            statement.setString(8, next.key().table().table());
            statement.setString(9, expected.tableId());
            statement.setLong(10, expected.generation());
            statement.setLong(EXPECTED_REVISION_PARAMETER, expected.revision());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Source schema head disappeared");
            }
        }
    }

    private static void bindCatalog(PreparedStatement statement, int offset, SourceCatalogDeployment deployment,
            SourceTableState table) throws SQLException {
        statement.setString(offset, deployment.catalog());
        statement.setString(offset + 1, deployment.incarnation());
        statement.setString(offset + 2, table.key().tenant());
    }
}
