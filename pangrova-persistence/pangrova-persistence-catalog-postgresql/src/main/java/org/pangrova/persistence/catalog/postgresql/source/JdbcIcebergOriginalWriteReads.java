package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.protocol.catalog.IcebergCdcReadParent;
import org.pangrova.protocol.catalog.IcebergTaskReadAccess;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

/** Original Iceberg V156 task point owner. The Worker cannot choose an independent catalog or metadata file. */
@Internal
public final class JdbcIcebergOriginalWriteReads implements IcebergTaskReadAccess {
    private final JdbcConnectionSource connections;

    public JdbcIcebergOriginalWriteReads(DataSource data) {
        connections = Objects.requireNonNull(data)::getConnection;
    }

    public record Prepared(SourceCatalogDeclaration declaration, UUID controlTableId,
            IcebergOriginalWriteParent parent) {
        public Prepared {
            Objects.requireNonNull(declaration);
            Objects.requireNonNull(controlTableId);
            Objects.requireNonNull(parent);
        }
    }

    /** Host-side planning/commit only, after the ordinary admitted SQL and exact output selection. */
    public Prepared parent(SourceCatalogDeployment deployment, SourceTableKey key, OptionalLong snapshot) {
        return transaction(c -> JdbcIcebergRetainedSnapshots.originalWriteParent(
                c, deployment, key, snapshot).orElseThrow(
                        () -> new IllegalStateException("No original accepted Iceberg write parent")));
    }

    @Override
    public IcebergOriginalWriteParent originalParent(OriginalSdkWriteAdmission.Iceberg original) {
        var allocation = original.allocation();
        return transaction(c -> {
            JdbcOriginalWorkerIssuance.requireActive(c, allocation);
            var key = new SourceTableKey(allocation.tenant(),
                    new SchemaTableName(allocation.schema(), allocation.table()));
            var selected = JdbcIcebergRetainedSnapshots.originalWriteParent(
                    c, allocation.deployment(), key, OptionalLong.empty()).orElseThrow(
                            () -> new IllegalStateException("Original issued Iceberg write parent is unavailable"));
            selected.parent().requireAllocation(allocation);
            return selected.parent();
        });
    }

    @Override
    public IcebergCdcReadParent cdcParent(OriginalSdkWriteAdmission.IcebergCdc original) {
        return transaction(c -> {
            var allocation = original.allocation();
            JdbcOriginalWorkerIssuance.requireActive(c, allocation);
            return JdbcIcebergRetainedSnapshots.originalCdcParent(c, allocation);
        });
    }

    @Override
    public IcebergCdcReadParent.Page cdcMembers(OriginalSdkWriteAdmission.IcebergCdc original,
            String parentDigest, int start, int limit) {
        return transaction(c -> {
            var allocation = original.allocation();
            JdbcOriginalWorkerIssuance.requireActive(c, allocation);
            return JdbcIcebergRetainedSnapshots.originalCdcMembers(c, allocation, parentDigest, start, limit);
        });
    }

    private <T> T transaction(Work<T> action) {
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                T result = action.run(connection);
                connection.commit();
                return result;
            } catch (RuntimeException | SQLException failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Original Iceberg parent transaction outcome is unconfirmed", failure);
        }
    }

    @FunctionalInterface
    private interface Work<T> {
        T run(Connection connection) throws SQLException;
    }
}
