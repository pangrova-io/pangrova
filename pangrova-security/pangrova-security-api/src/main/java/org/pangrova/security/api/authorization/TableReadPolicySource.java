package org.pangrova.security.api.authorization;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.mask.ColumnMaskSource;
import org.pangrova.security.api.mask.TableColumnMasks;
import org.pangrova.security.api.rowfilter.RowFilterSource;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Captures table policy authority during one synchronous protected read. */
@Internal
@FunctionalInterface
public interface TableReadPolicySource {
    /** Binds the exact requested tables to one known subject. */
    Map<Target, PolicyRead> bind(UserIdentity user, Set<String> roles, Set<Target> targets);

    /** Exact selected physical identity, not permission to open a live serving connector. */
    record MetadataScope(SourceCatalogDeployment deployment, String tenant, TableIdentity physical) {
        public MetadataScope {
            Objects.requireNonNull(deployment, "deployment");
            Objects.requireNonNull(physical, "physical");
            if (tenant == null || tenant.isBlank()) {
                throw new IllegalArgumentException("Exact metadata policy scope requires a tenant");
            }
        }
    }

    record Target(String catalog, String schema, String table, Optional<MetadataScope> metadataScope) {
        public Target {
            Objects.requireNonNull(metadataScope, "metadataScope");
            if (metadataScope.isPresent() && !catalog.equals(metadataScope.orElseThrow().deployment().catalog())) {
                throw new IllegalArgumentException("Exact metadata policy scope names another catalog");
            }
        }

        public Target(String catalog, String schema, String table) {
            this(catalog, schema, table, Optional.empty());
        }
    }

    /** Evaluates one table under the authority captured for this read. */
    interface PolicyRead {
        /** Returns the applicable row constraint for the bound subject. */
        Optional<String> rowFilter();

        /** Returns the applicable masks by column for the bound subject. */
        TableColumnMasks columnMasks();

        /** Checks all columns, including columns absent from the scan's output. */
        boolean hasApplicableMask();
    }

    /** Composes independent policy sources for standalone and injected authorities. */
    static TableReadPolicySource separate(RowFilterSource filters, ColumnMaskSource masks) {
        Objects.requireNonNull(filters, "filters");
        Objects.requireNonNull(masks, "masks");
        return (user, roles, targets) -> {
            Map<Target, PolicyRead> policies = new LinkedHashMap<>();
            for (var target : targets) {
                if (target.metadataScope().isPresent()) {
                    throw new AuthorizationDeniedException("Exact metadata policy authority is unavailable");
                }
                policies.put(target, new PolicyRead() {
                    @Override
                    public Optional<String> rowFilter() {
                        return filters.getFilter(user, roles, target.catalog(), target.schema(), target.table());
                    }

                    @Override
                    public TableColumnMasks columnMasks() {
                        return masks.getMasks(user, roles, target.catalog(), target.schema(), target.table());
                    }

                    @Override
                    public boolean hasApplicableMask() {
                        return masks.hasApplicableMask(user, roles, target.catalog(), target.schema(), target.table());
                    }
                });
            }
            return Map.copyOf(policies);
        };
    }
}
