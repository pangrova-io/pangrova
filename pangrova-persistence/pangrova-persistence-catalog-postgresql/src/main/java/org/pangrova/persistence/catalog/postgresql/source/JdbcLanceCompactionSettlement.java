package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

/** Retains the original Lance settlement domain and result role; shared validation is format independent. */
final class JdbcLanceCompactionSettlement {
    private JdbcLanceCompactionSettlement() {}

    static String requireComplete(Connection connection, CompactionPlan plan,
            CompactionMaintenance.SettlementSource settlements, Optional<CatalogObjectMembership.Scope> physical)
            throws SQLException {
        return JdbcCompactionSettlement.requireComplete(connection, plan, settlements,
                physical.map(scope -> new JdbcCompactionSettlement.Physical(scope,
                        id -> LanceCompactionAuthority.stageResultUri(scope.tableRoot(), id))),
                "Lance", "pangrova-lance-compaction-settlement-v1");
    }
}
