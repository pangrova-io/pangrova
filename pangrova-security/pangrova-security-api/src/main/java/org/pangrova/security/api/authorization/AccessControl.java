package org.pangrova.security.api.authorization;

import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.EmptySelectedRead;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.common.api.annotation.Stable;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.mask.TableColumnMasks;

import java.util.Optional;
import java.util.Set;

/**
 * Access control SPI for imperative privilege checks and declarative policy retrieval.
 * Stable contract — implementations reside in pangrova-security.
 *
 * <p>Composed from focused sub-interfaces for catalog, schema, table, and column
 * access control. Consumers that only need a subset of checks can depend on the
 * narrower sub-interface instead.</p>
 */
@Stable(since = "1.0")
public interface AccessControl
        extends CatalogAccessControl, SchemaAccessControl, TableAccessControl, ColumnAccessControl,
        StorageProfileAccessControl, FileSpaceAccessControl, ModelAccessControl, ViewAccessControl {

    /** Binds one synchronous plan authorization pass to its authenticated subject. */
    default ReadAuthorization beginReadAuthorization(UserIdentity user) {
        return new ReadAuthorization() {
            @Override
            public void requireSelect(String catalog, String schema, String table) {
                checkCanSelectFromTable(user, catalog, schema, table);
            }

            @Override
            public void requireUnfilteredMetadata(String catalog, String schema, String table) {
                checkCanReadTableMetadata(user, catalog, schema, table);
            }

            @Override
            public Optional<String> rowFilter(String catalog, String schema, String table) {
                return getRowFilter(user, catalog, schema, table);
            }

            @Override
            public TableColumnMasks columnMasks(String catalog, String schema, String table) {
                return getColumnMasks(user, catalog, schema, table);
            }
        };
    }

    /** Check an original event history operation. No storage reader or snapshot is granted. */
    default void checkRetainedEventHistory(UserIdentity user, String tenant,
            String catalog, String schema, String table, boolean merge) {
        var authorization = beginReadAuthorization(user);
        authorization.requireSelect(catalog, schema, table);
        authorization.requireUnfilteredMetadata(catalog, schema, table);
        if (merge) {
            checkCanAlterTable(user, catalog, schema, table);
            var masks = authorization.columnMasks(catalog, schema, table);
            if (authorization.rowFilter(catalog, schema, table).isPresent()
                    || org.pangrova.connector.api.metadata.RealtimeCdcEventSchema.names().stream()
                            .anyMatch(column -> masks.mask(column).isPresent())) {
                throw new AuthorizationDeniedException("Event maintenance requires every unfiltered and unmasked column");
            }
        }
    }

    /** Binds exact metadata-only read scopes through the same authenticated authorization pass. */
    default ReadAuthorization beginReadAuthorization(UserIdentity user,
            Set<TableReadPolicySource.Target> metadataTargets) {
        if (!metadataTargets.isEmpty()) {
            throw new AuthorizationDeniedException("Exact metadata policy authority is unavailable");
        }
        return beginReadAuthorization(user);
    }

    /** Read privilege and policy evaluation for the same authenticated subject and plan. */
    interface ReadAuthorization {
        /** Supplies the already authorized targets for the forthcoming policy pass. */
        default void preparePolicies(Set<TableReadPolicySource.Target> targets) {
            // Independent policy providers evaluate each target through their existing access control.
        }

        /** Recheck a compiled physical read under this subject before any policy is evaluated. */
        default void requireSelected(SelectedTableRead selected) {
            throw new AuthorizationDeniedException("Selected physical table authorization is unavailable");
        }

        /** Recheck an original query-bound empty declaration; never infer it from a missing snapshot. */
        default void requireEmpty(EmptySelectedRead proof, ConnectorQueryAuthority owner) {
            throw new AuthorizationDeniedException("Selected empty table authorization is unavailable");
        }

        void requireSelect(String catalog, String schema, String table);

        void requireUnfilteredMetadata(String catalog, String schema, String table);

        Optional<String> rowFilter(String catalog, String schema, String table);

        TableColumnMasks columnMasks(String catalog, String schema, String table);
    }
}
