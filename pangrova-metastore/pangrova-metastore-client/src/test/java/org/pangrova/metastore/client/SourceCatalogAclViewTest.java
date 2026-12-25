package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.SourceCatalogAclView.Catalog;
import org.pangrova.metastore.client.SourceCatalogAclView.Grant;
import org.pangrova.metastore.client.SourceCatalogAclView.Observation;
import org.pangrova.metastore.client.SourceCatalogAclView.Privilege;
import org.pangrova.metastore.client.SourceCatalogAclView.RoleGrants;

import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class SourceCatalogAclViewTest {
    private static final Instant AT = Instant.parse("2026-01-01T00:00:00Z");

    private static Grant grant(long id, String privilege, String objectType, String catalog,
            String schema, String table, String column) {
        return new Grant(id, privilege, objectType, catalog, schema, table, column,
                false, false, "owner", AT, null);
    }

    private static Catalog catalog(String name, List<String> tenants) {
        return new Catalog(name, "inc", 1, "aa".repeat(32), "lance", "CONNECTOR", "ACTIVE",
                "SERVING", tenants);
    }

    private static Observation observation(List<String> allowedCatalogs, List<String> allowedSchemas,
            List<Grant> grants, List<Catalog> catalogs) {
        return new Observation("tenant-a", "alice", 2, 9, AT, AT.plusSeconds(4), true,
                allowedCatalogs, allowedSchemas, "member", List.of("reader"),
                List.of(new RoleGrants("reader", grants)), catalogs, false, false);
    }

    @Test
    void exactPrivilegeHierarchyWildcardsAndObjectTypesMatchOriginalAclSemantics() {
        var grants = List.of(
                grant(1, "SELECT", "TABLE", "lake", "raw", "events", null),
                grant(2, "SHOW_SCHEMAS", "CATALOG", "lake", null, null, null),
                grant(3, "SHOW_TABLES", "SCHEMA", "lake", "raw", null, null),
                grant(4, "SHOW_COLUMNS", "TABLE", "lake", "raw", "events", null),
                grant(5, "INSERT", "TABLE", "lake", "raw", "events", null),
                grant(6, "SELECT", "TABLE", "lake", "raw", "events", "secret"),
                grant(7, "SELECT", "STORAGE_PROFILE", "lake", "raw", "events", null));
        var acl = observation(List.of("lake"), List.of("raw"), grants, List.of(catalog("lake", List.of("tenant-a"))));
        assertTrue(acl.canSelectTable("lake", "raw", "events"));
        assertFalse(acl.canSelectTable("lake", "raw", "other"));
        assertFalse(acl.canSelectTable("lake", "other", "events"));
        assertTrue(acl.canShowSchemas("lake"));
        assertTrue(acl.canShowTables("lake", "raw"));
        assertTrue(acl.canShowColumns("lake", "raw", "events"));
        assertFalse(acl.canShowColumns("lake", "raw", "other"));
    }

    @Test
    void catalogSchemaTableShapesDoNotCollapseIntoSinglePrivilege() {
        var grants = List.of(
                grant(1, "SELECT", "TABLE", "lake", "raw", "events", null),
                grant(2, "SHOW_SCHEMAS", "CATALOG", "lake", null, null, null),
                grant(3, "SHOW_TABLES", "SCHEMA", "lake", "raw", null, null),
                grant(4, "SHOW_COLUMNS", "TABLE", "lake", "raw", "events", null),
                grant(5, "INSERT", "TABLE", "lake", "raw", "events", null));
        var acl = observation(List.of("lake"), List.of("raw"), grants, List.of(catalog("lake", List.of("tenant-a"))));
        assertFalse(acl.canAccessSchema("lake", "raw"), "table SELECT never satisfies schema SELECT");
        assertFalse(acl.canAccessCatalog("lake"), "schema/table grants never satisfy catalog SELECT");
        assertFalse(acl.authorized(Privilege.SHOW_TABLES, "lake", "raw", "events"));
        assertFalse(acl.authorized(Privilege.SHOW_COLUMNS, "lake", "raw", null));
        assertFalse(acl.authorized(Privilege.SHOW_SCHEMAS, "lake", "raw", null));
        assertFalse(acl.canShowColumns("lake", "raw", "other"));
    }

    @Test
    void ownerAndAllImplySpecificPrivilegesOnlyWithMatchingScope() {
        var grants = List.of(grant(1, "ALL", "CATALOG", "lake", null, null, null));
        var all = observation(List.of("lake"), List.of(), grants, List.of(catalog("lake", List.of())));
        assertTrue(all.canAccessCatalog("lake"));
        assertTrue(all.canAccessSchema("lake", "any"));
        assertTrue(all.canSelectTable("lake", "any", "any"));
        assertTrue(all.canShowSchemas("lake"));
        assertTrue(all.canShowTables("lake", "any"));
        assertTrue(all.canShowColumns("lake", "any", "any"));
        assertFalse(all.canSelectTable("other", "any", "any"));
        var narrow = observation(List.of("lake"), List.of(),
                List.of(grant(1, "ALL", "SCHEMA", "lake", "raw", null, null)),
                List.of(catalog("lake", List.of())));
        assertFalse(narrow.canAccessCatalog("lake"));
        assertTrue(narrow.canAccessSchema("lake", "raw"));
        var wildcard = observation(List.of("lake"), List.of(),
                List.of(grant(1, "OWNER", "TABLE", "*", "*", "*", null)),
                List.of(catalog("lake", List.of())));
        assertTrue(wildcard.canSelectTable("lake", "raw", "events"));
        assertTrue(wildcard.canShowColumns("lake", "raw", "events"));
    }

    @Test
    void tenantAllowedListsCatalogRosterAndMissingGrantsNeverDefaultAllow() {
        var grants = List.of(grant(1, "SELECT", "CATALOG", "lake", null, null, null));
        var allowed = observation(List.of("lake"), List.of("raw"), grants,
                List.of(catalog("lake", List.of("tenant-a"))));
        assertTrue(allowed.canAccessCatalog("lake"));
        assertFalse(allowed.canAccessSchema("lake", "hidden"), "tenant allowed schema excludes");
        assertFalse(allowed.authorized(Privilege.SELECT, "other", null, null));
        var foreignCatalog = observation(List.of("lake"), List.of("raw"), grants,
                List.of(catalog("lake", List.of("tenant-b"))));
        assertFalse(foreignCatalog.catalogVisibleToTenant("lake"));
        var restricted = observation(List.of("other"), List.of("raw"), grants,
                List.of(catalog("lake", List.of("tenant-a"))));
        assertFalse(restricted.catalogVisibleToTenant("lake"));
        var noGrants = observation(List.of("lake"), List.of("raw"), List.of(),
                List.of(catalog("lake", List.of("tenant-a"))));
        assertTrue(noGrants.findCatalog("lake").isPresent());
        assertFalse(noGrants.canAccessCatalog("lake"));
        assertFalse(noGrants.canAccessSchema("lake", "raw"));
        assertTrue(noGrants.visibleCatalogNames().isEmpty());
        assertThrows(IllegalArgumentException.class, () -> new Observation("tenant-a", "alice", 2, 9,
                AT, AT.plusSeconds(4), false, List.of(), List.of(), "member", List.of("reader"),
                List.of(new RoleGrants("reader", List.of())), List.of(), false, false));
    }
}
