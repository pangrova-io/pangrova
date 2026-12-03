package org.pangrova.persistence.workflow.postgresql.file;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.catalog.postgresql.source.JdbcAcceptedSourceWriteProof;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.file.api.importing.StageImportDestinationBaseReader;
import org.pangrova.table.api.ownership.TableControlRecord;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.Objects;

/** Captures the exact selected destination base in one independently owned read transaction. */
public final class JdbcStageImportBaseReader implements StageImportDestinationBaseReader {
    private final JdbcConnectionSource connections;

    public JdbcStageImportBaseReader(DataSource dataSource) {
        this.connections = Objects.requireNonNull(dataSource)::getConnection;
    }

    @Override
    public long currentBase(TableControlRecord target, String tenant) {
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            var deployment = new SourceCatalogDeployment(target.catalog(), target.catalogIncarnationId(),
                    target.catalogRevision());
            var key = new SourceTableKey(tenant, new SchemaTableName(target.schema(), target.table()));
            long version = JdbcAcceptedSourceWriteProof.captureCurrentBase(connection, deployment,
                    key, target.formatTableUuid()).version();
            connection.commit();
            return version;
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot capture exact Stage destination base", failure);
        }
    }
}
