package org.pangrova.coordinator.query.statement.dml;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.HashMap;

/** Fail-closed gate used until generated expressions are present in the Native write plan. */
public final class GeneratedColumnWriteGuard {

    private GeneratedColumnWriteGuard() {}

    /**
     * Rejects a write that would otherwise commit source values without
     * materializing or durably scheduling its generated columns.
     */
    public static void requireNativeMaterializationPlan(
            ConnectorTableMetadata table,
            ConnectorSession session,
            QualifiedTableName tableName,
            String operation,
            org.pangrova.coordinator.generation.port.GeneratedValueOperations
                    materializationCoordinator,
            UserIdentity user) {
        requireNativeMaterializationPlan(table, session, tableName, operation, materializationCoordinator, user,
                false);
    }

    /** The parser, not a caller property, identifies the qualified ordinary INSERT route. */
    public static void requireNativeMaterializationPlan(ConnectorTableMetadata table, ConnectorSession session,
            QualifiedTableName tableName, String operation,
            org.pangrova.coordinator.generation.port.GeneratedValueOperations materializationCoordinator,
            UserIdentity user, boolean ordinaryInsert) {
        requirePlan(table, session, operation, user, (definitions, principal) -> {
            if (materializationCoordinator == null) {
                throw new PangrovaException(
                        PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                        operation + " targets generated columns, but the durable Native "
                                + "materialization control plane is not installed");
            }
            materializationCoordinator.requireWritePreflight(
                    tableName, definitions, principal, session, operation, ordinaryInsert);
        });
    }

    /** Run exactly one authority's preflight with the authenticated connector tenant. */
    public static void requirePlan(ConnectorTableMetadata table, ConnectorSession session,
            String operation, UserIdentity user,
            java.util.function.BiConsumer<org.pangrova.protocol.v2.GeneratedColumnSet, UserIdentity> preflight) {
        var definitions = GeneratedColumnMetadataCodec.decode(table.properties());
        if (definitions.getDefinitionsCount() == 0) {
            return;
        }
        String tenantId = session.getProperties().get("tenant_id");
        if (user == null || user.principal() == null || user.principal().isBlank()
                || tenantId == null || tenantId.isBlank()) {
            throw new PangrovaException(PangrovaErrorCode.ACCESS_DENIED,
                    operation + " requires an authenticated user and resolved tenant "
                            + "for generated-column materialization");
        }
        var attributes = new HashMap<>(user.attributes());
        attributes.remove("tenantId");
        attributes.put("tenant_id", tenantId);
        preflight.accept(definitions, new UserIdentity(
                user.principal(), user.groups(), attributes, user.authenticatedAt()));
    }
}
