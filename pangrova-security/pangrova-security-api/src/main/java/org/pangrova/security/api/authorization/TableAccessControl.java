package org.pangrova.security.api.authorization;

import org.pangrova.security.api.identity.UserIdentity;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Set;

/**
 * Access control for table-level operations including select, insert, delete,
 * create, drop, alter, rename, and column-level visibility.
 */
@Experimental
public interface TableAccessControl {

    /** Permit a definition to reference a SELECT source. Physical reads require a selected input and policy. */
    default void checkCanReferenceSource(UserIdentity user, String tenant, String catalog, String schema,
            String table) {
        checkCanSelectFromTable(user, catalog, schema, table);
    }

    /** Admit a RUN statement. Each data read must independently authorize its selected physical input. */
    default void checkQualityRun(UserIdentity user, String tenant, String catalog, String schema,
            String table) {
        checkCanSelectFromTable(user, catalog, schema, table);
    }

    /** Access to a rule definition never grants data reads, including execution of the rule. */
    default void checkQualityRuleMetadata(UserIdentity user, String tenant, String catalog,
            String schema, String table, boolean mutation) {
        checkCanSelectFromTable(user, catalog, schema, table);
        if (mutation) checkCanAlterTable(user, catalog, schema, table);
    }

    /** Registration requires CREATE_TABLE and removal requires ALTER. Neither grants a data read. */
    default void checkExternalRegistration(UserIdentity user, String catalog, String schema,
            String table, boolean register) {
        if (register) checkCanCreateTable(user, catalog, schema, table);
        else checkCanAlterTable(user, catalog, schema, table);
    }

    void checkCanSelectFromTable(UserIdentity user, String catalog, String schema, String table);

    /**
     * Requires full base-table SELECT and authority to read its unfiltered metadata.
     * Counts, paths, partition values and summaries cannot bypass applicable base row filters or masks.
     * The table argument is the base relation, not the metadata suffix name.
     */
    void checkCanReadTableMetadata(UserIdentity user, String catalog, String schema, String table);

    void checkCanInsertIntoTable(UserIdentity user, String catalog, String schema, String table);

    void checkCanUpdateTable(UserIdentity user, String catalog, String schema, String table);

    void checkCanDeleteFromTable(UserIdentity user, String catalog, String schema, String table);

    void checkCanCreateTable(UserIdentity user, String catalog, String schema, String table);

    void checkCanDropTable(UserIdentity user, String catalog, String schema, String table);

    void checkCanAlterTable(UserIdentity user, String catalog, String schema, String table);

    void checkCanRenameTable(UserIdentity user, String catalog, String schema, String oldTable,
                             String newCatalog, String newSchema, String newTable);

    void checkCanShowColumns(UserIdentity user, String catalog, String schema, String table);

    void checkCanSelectFromColumns(UserIdentity user, String catalog, String schema,
                                   String table, Set<String> columns);
}
