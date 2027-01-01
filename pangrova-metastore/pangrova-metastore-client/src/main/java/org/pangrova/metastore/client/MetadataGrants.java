package org.pangrova.metastore.client;

import org.pangrova.metastore.client.SourceCatalogAclView.Grant;
import org.pangrova.metastore.client.SourceCatalogAclView.RoleGrants;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** One observation's original roster and derived namespace privileges. No cross-revision cache. */
public final class MetadataGrants {
    private record Scope(String catalog, String schema, String table) {
        private static String pattern(String field) {
            return "*".equals(field) ? null : field;
        }

        static Scope of(Grant grant) {
            return new Scope(pattern(grant.catalog()), pattern(grant.schema()), pattern(grant.table()));
        }
    }

    private static final List<String> CHECKS = List.of("SELECT", "SHOW_SCHEMAS", "SHOW_TABLES", "SHOW_COLUMNS",
            "CREATE_TABLE", "ALTER", "INSERT", "DROP", "RENAME_TABLE", "CREATE_SCHEMA", "ALTER_SCHEMA", "DROP_SCHEMA",
            "UPDATE", "DELETE");
    private final List<RoleGrants> roles;
    private final Map<Scope, Integer> index;

    /** Copy the original role records and compile their table and namespace privileges once. */
    public MetadataGrants(List<RoleGrants> grants) {
        roles = List.copyOf(grants);
        var compiled = new HashMap<Scope, Integer>();
        for (RoleGrants role : roles) {
            for (Grant grant : role.grants()) {
                if (!grant.namespaceGrant()) continue;
                int bits = 0;
                for (int i = 0; i < CHECKS.size(); i++) {
                    if (grant.implies(CHECKS.get(i))) bits |= 1 << i;
                }
                if (bits != 0) compiled.merge(Scope.of(grant), bits, (a, b) -> a | b);
            }
        }
        index = Map.copyOf(compiled);
    }

    public List<RoleGrants> roles() { return roles; }

    /** Exact targets may match an explicit component or a wildcard. A missing level matches only a wildcard. */
    boolean covers(String privilege, String catalog, String schema, String table) {
        int check = CHECKS.indexOf(privilege);
        if (check < 0) throw new IllegalArgumentException("Unknown metadata scope privilege");
        int mask = 1 << check;
        for (int c = 0; c <= 1; c++) {
            for (int s = 0; s <= (schema == null ? 0 : 1); s++) {
                for (int t = 0; t <= (table == null ? 0 : 1); t++) {
                    var scope = new Scope(c == 0 ? null : catalog, s == 0 ? null : schema, t == 0 ? null : table);
                    if ((index.getOrDefault(scope, 0) & mask) != 0) return true;
                }
            }
        }
        return false;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof MetadataGrants that && roles.equals(that.roles);
    }

    @Override
    public int hashCode() { return roles.hashCode(); }
}
