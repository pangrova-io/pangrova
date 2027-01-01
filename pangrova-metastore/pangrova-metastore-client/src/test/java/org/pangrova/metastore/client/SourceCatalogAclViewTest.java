package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.SourceCatalogAclView.Catalog;
import org.pangrova.metastore.client.SourceCatalogAclView.Grant;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.metastore.client.SourceCatalogAclView.Observation;
import org.pangrova.metastore.client.SourceCatalogAclView.Privilege;
import org.pangrova.metastore.client.SourceCatalogAclView.RoleGrants;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
                new MetadataGrants(List.of(new RoleGrants("reader", grants))), catalogs, false, false);
    }

    @Test
    void lanceRegistrationAndDdlRequireTheirOwnActions() {
        var lake = List.of(catalog("lake", List.of("tenant-a")));
        var create = List.of(grant(1, "CREATE_TABLE", "SCHEMA", "lake", "raw", null, null));
        var allowed = observation(List.of(), List.of("raw"), create, lake);
        assertTrue(allowed.canChangeRegistration("lake", "raw", true));
        assertFalse(allowed.canChangeRegistration("lake", "raw", false));
        assertFalse(allowed.canChangeRegistration("lake", "other", true));
        assertTrue(allowed.canManage(ManagedDdl.CREATE_TABLE, "lake", "raw"));
        assertFalse(allowed.canManage(ManagedDdl.DROP, "lake", "raw"));
        var alter = List.of(grant(1, "ALTER", "SCHEMA", "lake", "raw", null, null));
        var removal = observation(List.of(), List.of(), alter, lake);
        assertTrue(removal.canChangeRegistration("lake", "raw", false));
        assertFalse(removal.canManage(ManagedDdl.ALTER, "lake", "raw"));
        var named = List.of(grant(1, "ALL", "TABLE", "lake", "raw", "orders", null));
        assertFalse(observation(List.of(), List.of(), named, lake).canChangeRegistration("lake", "raw", false));
        assertFalse(observation(List.of(), List.of(), create, List.of(catalog("lake", List.of("tenant-b"))))
                .canChangeRegistration("lake", "raw", true));
    }

    @Test
    void managedPaimonRequiresSchemaWideDdlInTheServingTenant() {
        var active = new Catalog("lake", "inc", 1, "aa".repeat(32), "paimon", "CONNECTOR", "ACTIVE",
                "SERVING", List.of("tenant-a"));
        var grants = List.of(grant(1, "ALL", "CATALOG", "lake", null, null, null));
        var allowed = observation(List.of(), List.of("raw"), grants, List.of(active));
        for (var action : ManagedDdl.values()) {
            assertEquals(action == ManagedDdl.CREATE_TABLE || action == ManagedDdl.ALTER || action == ManagedDdl.DROP,
                    allowed.canManage(action, "lake", "raw"));
        }
        assertFalse(allowed.canManage(ManagedDdl.CREATE_TABLE, "lake", "other"));
        var create = List.of(grant(1, "CREATE_TABLE", "SCHEMA", "lake", "raw", null, null));
        assertTrue(observation(List.of(), List.of(), create, List.of(active))
                .canManage(ManagedDdl.CREATE_TABLE, "lake", "raw"));
        assertFalse(observation(List.of(), List.of(), List.of(), List.of(active))
                .canManage(ManagedDdl.CREATE_TABLE, "lake", "raw"));
        var alter = List.of(grant(1, "ALTER", "SCHEMA", "lake", "raw", null, null));
        var alterOnly = observation(List.of(), List.of(), alter, List.of(active));
        assertTrue(alterOnly.canManage(ManagedDdl.ALTER, "lake", "raw"));
        assertFalse(alterOnly.canManage(ManagedDdl.CREATE_TABLE, "lake", "raw"));
        assertFalse(alterOnly.canManage(ManagedDdl.ALTER, "lake", "other"));
        assertFalse(observation(List.of(), List.of(), create, List.of(active))
                .canManage(ManagedDdl.ALTER, "lake", "raw"));
        var single = List.of(grant(1, "ALTER", "TABLE", "lake", "raw", "orders", null));
        assertFalse(observation(List.of(), List.of(), single, List.of(active))
                .canManage(ManagedDdl.ALTER, "lake", "raw"));
        var named = List.of(grant(1, "CREATE_TABLE", "TABLE", "lake", "raw", "orders", null));
        assertFalse(observation(List.of(), List.of(), named, List.of(active))
                .canManage(ManagedDdl.CREATE_TABLE, "lake", "raw"));
        for (var rejected : List.of(
                new Catalog("lake", "inc", 1, "aa".repeat(32), "paimon", "CONNECTOR", "ACTIVE",
                        "SERVING", List.of("tenant-b")),
                new Catalog("lake", "inc", 1, "aa".repeat(32), "paimon", "CONNECTOR", "ACTIVE",
                        "PRIVATE_RETAINED_METADATA", List.of()),
                new Catalog("lake", "inc", 1, "aa".repeat(32), "paimon", "CONNECTOR", "SUSPENDED",
                        "SERVING", List.of()),
                new Catalog("lake", "inc", 1, "aa".repeat(32), "hive", "CONNECTOR", "ACTIVE",
                        "SERVING", List.of()))) {
            var blocked = observation(List.of(), List.of(), grants, List.of(rejected));
            assertFalse(blocked.canManage(ManagedDdl.CREATE_TABLE, "lake", "raw"));
            assertFalse(blocked.canManage(ManagedDdl.ALTER, "lake", "raw"));
            assertFalse(blocked.canManage(ManagedDdl.DROP, "lake", "raw"));
        }
    }

    @Test
    void dropNeedsItsOwnGrantAndCannotFollowAnOldNamedTableIntoAReplacement() {
        for (String provider : List.of("lance", "paimon", "iceberg")) {
            var active = List.of(new Catalog("lake", "inc", 1, "aa".repeat(32), provider, "CONNECTOR",
                    "ACTIVE", "SERVING", List.of("tenant-a")));
            var scoped = List.of(grant(1, "DROP", "SCHEMA", "lake", "raw", null, null));
            var allowed = observation(List.of(), List.of(), scoped, active);
            assertTrue(allowed.canManage(ManagedDdl.DROP, "lake", "raw"));
            assertFalse(allowed.canManage(ManagedDdl.DROP, "lake", "other"));
            assertFalse(allowed.canManage(ManagedDdl.CREATE_TABLE, "lake", "raw"));
            assertFalse(allowed.canManage(ManagedDdl.RENAME_TABLE, "lake", "raw"));
            var named = List.of(grant(1, "DROP", "TABLE", "lake", "raw", "orders", null));
            assertFalse(observation(List.of(), List.of(), named, active)
                    .canManage(ManagedDdl.DROP, "lake", "raw"));
            var unrelated = List.of(grant(1, "ALTER", "SCHEMA", "lake", "raw", null, null),
                    grant(2, "CREATE_TABLE", "SCHEMA", "lake", "raw", null, null));
            assertFalse(observation(List.of(), List.of(), unrelated, active)
                    .canManage(ManagedDdl.DROP, "lake", "raw"));
        }
    }

    @Test
    void renameRequiresSchemaCoverageOnEachSideIndependentOfCreateAndDrop() {
        for (String provider : List.of("lance", "paimon", "iceberg")) {
            var roster = List.of(new Catalog("lake", "inc", 1, "aa".repeat(32), provider, "CONNECTOR",
                    "ACTIVE", "SERVING", List.of("tenant-a")));
            var acl = observation(List.of(), List.of(), List.of(
                    grant(1, "RENAME_TABLE", "SCHEMA", "lake", "raw", null, null),
                    grant(2, "RENAME_TABLE", "TABLE", "lake", "other", "new_name", null),
                    grant(3, "CREATE_TABLE", "SCHEMA", "lake", "other", null, null)), roster);
            assertTrue(acl.canManage(ManagedDdl.RENAME_TABLE, "lake", "raw"));
            assertFalse(acl.canManage(ManagedDdl.DROP, "lake", "raw"));
            assertFalse(acl.canManage(ManagedDdl.CREATE_TABLE, "lake", "raw"));
            assertFalse(acl.canManage(ManagedDdl.RENAME_TABLE, "lake", "other"));
            assertTrue(acl.canManage(ManagedDdl.CREATE_TABLE, "lake", "other"));
            var named = observation(List.of(), List.of(),
                    List.of(grant(1, "SELECT", "TABLE", "lake", "other", "new_name", null)), roster);
            assertTrue(named.canSelectTable("lake", "other", "new_name"));
            assertFalse(named.canSelectAllTables("lake", "other"));
            var scoped = observation(List.of(), List.of(),
                    List.of(grant(1, "SELECT", "SCHEMA", "lake", "other", null, null)), roster);
            assertTrue(scoped.canSelectAllTables("lake", "other"));
        }
    }

    @Test
    void aPartialListingCannotSurviveRevocationOrReuseAnOlderAcl() {
        var lake = catalog("lake", List.of("tenant-a"));
        var show = grant(1, "SHOW_TABLES", "SCHEMA", "lake", "raw", null, null);
        var select = grant(2, "SELECT", "TABLE", "lake", "raw", "orders", null);
        var original = observation(List.of(), List.of(), List.of(show, select), List.of(lake));
        var revoked = observation(List.of(), List.of(), List.of(show), List.of(lake));
        var replacement = new Catalog("lake", "next", 2, "bb".repeat(32), "lance", "CONNECTOR",
                "ACTIVE", "SERVING", List.of("tenant-a"));
        var current = listing(original, 2, 10, lake);
        assertTrue(current.confirmsTableListing(original, "lake", "raw"));
        assertTrue(revoked.canShowTables("lake", "raw"));
        assertFalse(listing(revoked, 3, 10, lake).confirmsTableListing(original, "lake", "raw"));
        assertFalse(listing(revoked, 2, 10, lake).confirmsTableListing(original, "lake", "raw"));
        assertFalse(listing(original, 3, 10, lake).confirmsTableListing(original, "lake", "raw"));
        assertFalse(listing(original, 2, 8, lake).confirmsTableListing(original, "lake", "raw"));
        assertFalse(listing(original, 2, 10, replacement).confirmsTableListing(original, "lake", "raw"));
    }

    private static Observation listing(Observation acl, long revision, long applied, Catalog catalog) {
        return new Observation(acl.tenant(), acl.principal(), revision, applied, AT, AT.plusSeconds(4), true,
                acl.allowedCatalogs(), acl.allowedSchemas(), acl.membershipRole(), acl.directRoles(), acl.grants(),
                List.of(catalog), true, true);
    }

    @Test
    void managedInsertRequiresSchemaCoverageAndCurrentTenantVisibility() {
        var roster = List.of(catalog("lake", List.of("tenant-a")));
        var grants = List.of(grant(1, "INSERT", "TABLE", "lake", "raw", "*", null));
        var named = List.of(grant(1, "INSERT", "TABLE", "lake", "raw", "orders", null),
                grant(2, "ALTER", "SCHEMA", "lake", "raw", null, null),
                grant(3, "SELECT", "TABLE", "lake", "raw", "*", null));
        assertTrue(observation(List.of(), List.of(), grants, roster).canInsertAllTables("lake", "raw"));
        assertFalse(observation(List.of(), List.of(), named, roster).canInsertAllTables("lake", "raw"));
        assertFalse(observation(List.of(), List.of(), grants, roster).canInsertAllTables("lake", "*"));
        assertFalse(observation(List.of(), List.of("sales"), grants, roster).canInsertAllTables("lake", "raw"));
        assertFalse(observation(List.of("other"), List.of(), grants, roster).canInsertAllTables("lake", "raw"));
        assertFalse(observation(List.of(), List.of(), grants, List.of(catalog("lake", List.of("tenant-b"))))
                .canInsertAllTables("lake", "raw"));
    }

    @Test
    void wildcardGrantStillRequiresAnExactTarget() {
        var acl = observation(List.of(), List.of(), List.of(grant(1, "ALL", "SCHEMA", "lake", "*", "*", null)),
                List.of(catalog("lake", List.of())));
        assertTrue(acl.canSelectTable("lake", "raw", "events"));
        assertFalse(acl.canSelectTable("lake", "raw", "*"));
        assertFalse(acl.canSelectTable("lake", "*", "events"));
        assertFalse(acl.canSelectTable("lake", "raw", " "));
        assertFalse(acl.canSelectTable("lake", "raw", "a".repeat(1025)));
        assertFalse(acl.canSelectTable("lake", "raw", "bad\0target"));
    }

    @Test
    void tablePrivilegesUseExactScopesAndTenantAllowlists() {
        var roster = List.of(catalog("lake", List.of("tenant-a")), catalog("other", List.of()),
                catalog("private", List.of("tenant-b")));
        var narrow = observation(List.of("lake"), List.of("raw"), List.of(
                grant(1, "CREATE_TABLE", "TABLE", "lake", "raw", "events", null),
                grant(2, "ALTER", "TABLE", "lake", "raw", "counts", null),
                grant(3, "ALL", "TABLE", "lake", "raw", "*", "restricted"),
                grant(4, "OWNER", "STAGE", "lake", "raw", "*", null),
                grant(5, "CREATE_VIEW", "TABLE", "lake", "raw", "counts", null)), roster);
        assertTrue(narrow.canCreateTable("lake", "raw", "events"));
        assertFalse(narrow.canCreateTable("lake", "raw", "counts"));
        assertFalse(narrow.canAlterTable("lake", "raw", "events"));
        assertTrue(narrow.canAlterTable("lake", "raw", "counts"));
        for (String privilege : List.of("OWNER", "ALL")) {
            var acl = observation(List.of("lake", "private"), List.of("raw"), List.of(
                    grant(1, privilege, "CATALOG", "*", null, null, null)), roster);
            assertTrue(acl.canCreateTable("lake", "raw", "events"));
            assertTrue(acl.canAlterTable("lake", "raw", "events"));
            assertFalse(acl.canCreateTable("other", "raw", "events"));
            assertFalse(acl.canAlterTable("private", "raw", "events"));
            assertFalse(acl.canCreateTable("lake", "blocked", "events"));
            assertFalse(acl.canAlterTable("lake", "raw", "*"));
            assertFalse(acl.canCreateTable("lake", "raw", null));
            assertFalse(acl.canAlterTable("lake", null, "events"));
        }
    }

    @Test
    void catalogCreationAndRemovalRequireDistinctGrants() {
        var roster = List.of(catalog("lake", List.of("tenant-a")));
        var create = observation(List.of(), List.of(),
                List.of(grant(1, "CREATE_CATALOG", "CATALOG", "*", null, null, null)), roster);
        assertTrue(create.canCreateCatalog("new_catalog"));
        assertFalse(create.canDropCatalog("lake"));
        var drop = observation(List.of(), List.of(),
                List.of(grant(1, "DROP_CATALOG", "CATALOG", "*", null, null, null)), roster);
        assertTrue(drop.canDropCatalog("lake"));
        assertFalse(drop.canDropCatalog("absent"));
        assertFalse(drop.canCreateCatalog("new_catalog"));
        assertFalse(drop.canAlterCatalog("lake"));
    }

    @Test
    void alterationRequiresCatalogGrantAndVisibleOriginal() {
        var roster = List.of(catalog("lake", List.of("tenant-a")));
        for (String privilege : List.of("OWNER", "ALL", "ALTER_CATALOG")) {
            var acl = observation(List.of(), List.of(),
                    List.of(grant(1, privilege, "CATALOG", "*", null, "*", null)), roster);
            assertTrue(acl.canAlterCatalog("lake"));
            assertFalse(acl.canAlterCatalog("absent"));
        }
        var denied = observation(List.of(), List.of(), List.of(
                grant(1, "ALTER_CATALOG", "SCHEMA", "lake", null, null, null),
                grant(2, "OWNER", "TABLE", "lake", null, null, null),
                grant(3, "SELECT", "CATALOG", "lake", null, null, null),
                grant(4, "ALL", "CATALOG", "other", null, null, null),
                grant(5, "ALTER_CATALOG", "CATALOG", "lake", "raw", null, null),
                grant(6, "ALTER_CATALOG", "CATALOG", "lake", null, null, "secret")), roster);
        assertFalse(denied.canAlterCatalog("lake"));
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
    void fileSpaceAndStorageProfileAclUseOriginalNamespaceAndObjectRules() {
        var grants = List.of(
                grant(1, "READ_STAGE", "STAGE", "lake", "raw", "events", null),
                grant(2, "USAGE_STAGE", "SCHEMA", "lake", "raw", null, null),
                grant(3, "CREATE_STAGE", "SCHEMA", "lake", "raw", null, null),
                grant(4, "READ_VOLUME", "VOLUME", "lake", "raw", "vol", null),
                grant(5, "OWNER", "STAGE", "lake", "raw", "owned", null),
                grant(6, "READ_STAGE", "STAGE", "lake", "raw", "events", "column"),
                grant(7, "READ_STAGE", "STORAGE_PROFILE", "lake", "raw", "events", null),
                grant(8, "READ_STORAGE_PROFILE", "STORAGE_PROFILE", "media", null, null, null),
                grant(9, "MANAGE_STORAGE_PROFILE", "STORAGE_PROFILE", "*", null, null, null),
                grant(10, "VIEW_STORAGE_PROFILE", "STORAGE_PROFILE", "media", null, "bad", null));
        var acl = observation(List.of("lake"), List.of("raw"), grants,
                List.of(catalog("lake", List.of("tenant-a"))));
        var readStage = new SourceCatalogAclView.FileCheck("READ_STAGE",
                SourceCatalogAclView.FileObject.STAGE, "lake", "raw", "events");
        assertTrue(acl.authorizedFile(readStage));
        // SCHEMA namespace grants cascade to every matching Stage inside the schema.
        assertTrue(acl.authorizedFile(SourceCatalogAclView.FileCheck.stage(
                "USAGE_STAGE", "lake", "raw", "other")));
        assertTrue(acl.authorizedFile(SourceCatalogAclView.FileCheck.stage(
                "CREATE_STAGE", "lake", "raw", null)));
        assertTrue(acl.authorizedFile(SourceCatalogAclView.FileCheck.volume(
                "READ_VOLUME", "lake", "raw", "vol")));
        assertTrue(acl.authorizedFile(SourceCatalogAclView.FileCheck.stage(
                "OWNER", "lake", "raw", "owned")));
        // Space kinds, target names, column-scoped and storage-profile grants stay isolated.
        assertFalse(acl.authorizedFile(SourceCatalogAclView.FileCheck.volume(
                "READ_VOLUME", "lake", "raw", "events")));
        assertFalse(acl.authorizedFile(SourceCatalogAclView.FileCheck.stage(
                "WRITE_STAGE", "lake", "raw", "events")));
        assertFalse(acl.authorizedFile(SourceCatalogAclView.FileCheck.stage(
                "OWNER", "lake", "raw", "events")));
        assertFalse(acl.authorizedFile(SourceCatalogAclView.FileCheck.stage(
                "READ_STAGE", "lake", "hidden", "events")));
        var malformed = observation(List.of("lake"), List.of("raw"),
                List.of(grant(20, "VIEW_STORAGE_PROFILE", "STORAGE_PROFILE", "media", null, "bad", null)),
                List.of(catalog("lake", List.of("tenant-a"))));
        assertFalse(malformed.authorizedFile(SourceCatalogAclView.FileCheck.storageProfile(
                "VIEW_STORAGE_PROFILE", "media")), "malformed profile grant must not cover");
        assertTrue(acl.authorizedFile(SourceCatalogAclView.FileCheck.storageProfile(
                "READ_STORAGE_PROFILE", "media")));
        assertTrue(acl.authorizedFile(SourceCatalogAclView.FileCheck.storageProfile(
                "VIEW_STORAGE_PROFILE", "other")), "MANAGE explicitly permits profile visibility");
        assertFalse(acl.authorizedFile(SourceCatalogAclView.FileCheck.storageProfile(
                "READ_STORAGE_PROFILE", "other")));
        assertThrows(IllegalArgumentException.class,
                () -> new SourceCatalogAclView.FileCheck("READ_STORAGE_PROFILE",
                        SourceCatalogAclView.FileObject.STORAGE_PROFILE, "media", null, "media"));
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
                new MetadataGrants(List.of(new RoleGrants("reader", List.of()))), List.of(), false, false));
    }

    @Test
    void indexedScopeChecksAgreeWithOriginalGrantsForAllObjectShapes() {
        String[] patterns = {null, "*", "lake", "other"};
        for (String privilege : List.of("SELECT", "ALL", "OWNER", "ALTER", "CREATE_TABLE", "SHOW_TABLES")) {
            for (String kind : List.of("CATALOG", "SCHEMA", "TABLE", "MODEL", "STAGE")) {
                for (String pattern : patterns) {
                    var original = grant(1, privilege, kind, pattern, "*", null, null);
                    var roster = new MetadataGrants(List.of(new RoleGrants("reader", List.of(original))));
                    for (String check : List.of("SELECT", "ALTER", "CREATE_TABLE", "SHOW_TABLES")) {
                        for (String table : new String[] {null, "events"}) {
                            assertEquals(original.implies(check) && original.coversScope("lake", "raw", table),
                                    roster.covers(check, "lake", "raw", table));
                        }
                    }
                }
            }
        }
    }

    @Test
    void sparseGrantsAndTheirRevocationAreScopedToOneRoster() {
        for (int factor : List.of(1, 10, 100)) {
            var unrelated = new ArrayList<Grant>();
            for (int i = 1; i <= factor * 10; i++) {
                unrelated.add(grant(i, "OWNER", "TABLE", "other", "raw", "table" + i, null));
            }
            var catalogs = List.of(catalog("lake", List.of()));
            var denied = observation(List.of(), List.of(), unrelated, catalogs);
            unrelated.add(grant(1001, "SELECT", "TABLE", "lake", "raw", "table512", null));
            var selected = observation(List.of(), List.of(), unrelated, catalogs);
            for (int i = 1; i <= 513; i++) {
                assertEquals(i == 512, selected.canSelectTable("lake", "raw", "table" + i));
                assertFalse(denied.canSelectTable("lake", "raw", "table" + i));
            }
            unrelated.remove(unrelated.size() - 1);
            var revoked = observation(List.of(), List.of(), unrelated, catalogs);
            assertFalse(revoked.canSelectTable("lake", "raw", "table512"));
            assertTrue(selected.canSelectTable("lake", "raw", "table512"));
        }
    }
}
