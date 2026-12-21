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

    private static final String DOMAIN = "pangrova-lance-compaction-settlement-v1";

    static JdbcCompactionSettlement.Expected capture(CompactionPlan plan,
            CompactionMaintenance.SettlementSource settlements) {
        return JdbcCompactionSettlement.capture(plan, pageVisitor -> settlements.visit(page -> {
            if (page.receipts().isEmpty()) {
                throw new IllegalArgumentException("Lance finalization requires its original finite settled pages");
            }
            pageVisitor.accept(page);
        }), DOMAIN);
    }

    static String requireComplete(Connection connection, CompactionPlan plan,
            JdbcCompactionSettlement.Expected settlements, Optional<CatalogObjectMembership.Scope> physical,
            java.util.function.Consumer<JdbcSettledMaintenanceStageObjects.Verified> verified) throws SQLException {
        return JdbcCompactionSettlement.requireComplete(connection, plan, settlements,
                physical.map(scope -> new JdbcCompactionSettlement.Physical(scope,
                        id -> LanceCompactionAuthority.stageResultUri(scope.tableRoot(), id))),
                "Lance", DOMAIN, verified);
    }
}
