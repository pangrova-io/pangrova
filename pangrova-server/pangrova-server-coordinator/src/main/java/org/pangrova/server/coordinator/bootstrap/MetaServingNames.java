package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/** Name projections bind each listing to one actor, catalog incarnation and authorization revision. */
record MetaServingNames(Access access, CatalogSnapshot catalog) {
    static QueryStateMachine requireOwner(Function<String, QueryStateMachine> states,
            ConnectorQueryAuthority query, String tenant, String principal) {
        var state = states.apply(query.queryId());
        if (state == null || query.isClosed() || state.isTerminal() || state.connectorAuthority() != query
                || !state.isOwnedBy(principal) || !tenant.equals(state.getTenantId())
                || !state.hasJournalOwnership() || !state.hasJournalPublisher()) {
            throw new SecurityException("Selected catalog requires the live admitted query owner");
        }
        return state;
    }

    List<String> schemas() {
        if (!access.canShowSchemas(catalog.name())) return List.of();
        return access.visibleNames(catalog, Optional.empty()).stream()
                .filter(name -> !reserved(name) && access.canAccessSchema(catalog.name(), name)).toList();
    }

    List<SchemaTableName> tables(Optional<String> schema) {
        var result = new ArrayList<SchemaTableName>();
        for (var name : schema.map(List::of).orElseGet(this::schemas)) {
            if (reserved(name) || !access.canAccessSchema(catalog.name(), name)
                    || !access.canShowTables(catalog.name(), name)) continue;
            for (var table : access.visibleNames(catalog, Optional.of(name))) {
                if (access.canSelectTable(catalog.name(), name, table)) result.add(new SchemaTableName(name, table));
            }
        }
        return List.copyOf(result);
    }

    static boolean reserved(String schema) {
        return InternalNamespace.SCHEMA_NAME.equalsIgnoreCase(schema) || InternalNamespace.isReservedSchema(schema);
    }
}
