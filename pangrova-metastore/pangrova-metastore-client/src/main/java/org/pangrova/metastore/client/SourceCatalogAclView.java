package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.SourceCatalogAclCatalog;
import org.pangrova.protocol.meta.v1.SourceCatalogAclGrant;
import org.pangrova.protocol.meta.v1.SourceCatalogAclObservation;
import org.pangrova.protocol.meta.v1.SourceCatalogAclRole;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Verified exact effective catalog/ACL view for one selected SourceAuthority cut.
 * The server supplies the active tenant membership, direct roles, complete role
 * grants, authorization revision and tenant-filtered current catalogs. Every
 * metadata visibility decision below applies the original privilege hierarchy
 * and wildcard coverage rules; no missing or foreign scope defaults to allow.
 */
@Internal
public final class SourceCatalogAclView {
    private static final int MAX_TEXT = 1024;
    private static final int MAX_CATALOG_TEXT = 2048;
    private static final int MAX_ROSTER = 4096;
    private static final Set<String> PRIVILEGES = Set.of(
            "OWNER", "ALL", "SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "DROP", "ALTER",
            "CREATE_TABLE", "CREATE_VIEW", "DROP_SCHEMA", "CREATE_SCHEMA", "ALTER_SCHEMA",
            "CREATE_CATALOG", "DROP_CATALOG", "ALTER_CATALOG", "MANAGE_STORAGE_PROFILE",
            "VIEW_STORAGE_PROFILE", "READ_STORAGE_PROFILE", "CREATE_VOLUME", "CREATE_EXTERNAL_VOLUME",
            "READ_VOLUME", "WRITE_VOLUME", "MANAGE_VOLUME", "CREATE_STAGE", "USAGE_STAGE", "READ_STAGE",
            "WRITE_STAGE", "USAGE_MODEL", "MANAGE_MODEL", "RENAME_TABLE", "SHOW_SCHEMAS", "SHOW_TABLES",
            "SHOW_COLUMNS", "EXECUTE_QUERY", "KILL_QUERY", "VIEW_QUERY", "SET_SESSION");
    private static final Set<String> OBJECT_TYPES = Set.of(
            "CATALOG", "SCHEMA", "TABLE", "STORAGE_PROFILE", "MODEL", "VOLUME", "STAGE");
    private static final Set<String> CATALOG_TYPES = Set.of("INTERNAL", "CONNECTOR", "FEDERATION");
    private static final Set<String> CATALOG_STATES = Set.of(
            "CREATING", "ACTIVE", "DEGRADED", "SUSPENDED", "DROPPING");
    private static final Set<String> DEPLOYMENT_USES = Set.of("SERVING", "PRIVATE_RETAINED_METADATA");

    private SourceCatalogAclView() {}

    /** Managed catalog actions checked again by the state machine at publication. */
    public enum ManagedDdl {
        CREATE_SCHEMA, ALTER_SCHEMA, DROP_SCHEMA, CREATE_TABLE, ALTER, DROP, RENAME_TABLE
    }

    /** The four SQL metadata privileges this read can evaluate. */
    public enum Privilege {
        SELECT("SELECT"),
        SHOW_SCHEMAS("SHOW_SCHEMAS"),
        SHOW_TABLES("SHOW_TABLES"),
        SHOW_COLUMNS("SHOW_COLUMNS");

        private final String wire;

        Privilege(String wire) { this.wire = wire; }

        String wire() { return wire; }
    }

    /** Original FILE/Stage/storage-profile target kind. */
    public enum FileObject {
        VOLUME, STAGE, STORAGE_PROFILE
    }

    /** One exact FILE/Stage/storage-profile target check. */
    public record FileCheck(String privilege, FileObject object, String catalog, String schema, String name) {
        private static final Set<String> VOLUME_PRIVILEGES = Set.of(
                "CREATE_VOLUME", "CREATE_EXTERNAL_VOLUME", "READ_VOLUME", "WRITE_VOLUME", "MANAGE_VOLUME");
        private static final Set<String> STAGE_PRIVILEGES = Set.of(
                "CREATE_STAGE", "USAGE_STAGE", "READ_STAGE", "WRITE_STAGE", "OWNER");
        private static final Set<String> PROFILE_PRIVILEGES = Set.of(
                "MANAGE_STORAGE_PROFILE", "VIEW_STORAGE_PROFILE", "READ_STORAGE_PROFILE");

        public FileCheck {
            requireText(privilege, "privilege", MAX_TEXT);
            Objects.requireNonNull(object, "object");
            switch (object) {
                case VOLUME -> {
                    if (!VOLUME_PRIVILEGES.contains(privilege)) {
                        throw new IllegalArgumentException("Invalid volume privilege");
                    }
                    requireTarget(catalog, "catalog");
                    requireTarget(schema, "schema");
                    boolean create = privilege.equals("CREATE_VOLUME")
                            || privilege.equals("CREATE_EXTERNAL_VOLUME");
                    if (create) {
                        if (name != null) throw new IllegalArgumentException("Volume create carries a target name");
                    } else {
                        requireTarget(name, "name");
                    }
                }
                case STAGE -> {
                    if (!STAGE_PRIVILEGES.contains(privilege)) {
                        throw new IllegalArgumentException("Invalid stage privilege");
                    }
                    requireTarget(catalog, "catalog");
                    requireTarget(schema, "schema");
                    if (privilege.equals("CREATE_STAGE")) {
                        if (name != null) throw new IllegalArgumentException("Stage create carries a target name");
                    } else {
                        requireTarget(name, "name");
                    }
                }
                case STORAGE_PROFILE -> {
                    if (!PROFILE_PRIVILEGES.contains(privilege)) {
                        throw new IllegalArgumentException("Invalid storage-profile privilege");
                    }
                    if (catalog != null || schema != null) {
                        throw new IllegalArgumentException("Storage-profile check carries a namespace target");
                    }
                    requireTarget(name, "name");
                }
                default -> throw new IllegalArgumentException("Unsupported file ACL object");
            }
        }

        public static FileCheck volume(String privilege, String catalog, String schema, String name) {
            return new FileCheck(privilege, FileObject.VOLUME, catalog, schema, name);
        }

        public static FileCheck stage(String privilege, String catalog, String schema, String name) {
            return new FileCheck(privilege, FileObject.STAGE, catalog, schema, name);
        }

        public static FileCheck storageProfile(String privilege, String name) {
            return new FileCheck(privilege, FileObject.STORAGE_PROFILE, null, null, name);
        }
    }

    /** One exact target check. Shape mirrors the selected privilege. */
    public record Check(Privilege privilege, String catalog, String schema, String table) {
        public Check {
            Objects.requireNonNull(privilege, "privilege");
            requireTarget(catalog, "catalog");
            if (schema != null) requireTarget(schema, "schema");
            if (table != null) requireTarget(table, "table");
            boolean shape = switch (privilege) {
                case SELECT -> table == null || schema != null;
                case SHOW_SCHEMAS -> schema == null && table == null;
                case SHOW_TABLES -> schema != null && table == null;
                case SHOW_COLUMNS -> schema != null && table != null;
            };
            if (!shape) throw new IllegalArgumentException("Invalid catalog ACL check target shape");
        }
    }

    /** One original grant; wildcard/null pattern behavior matches PrivilegeGrant. */
    public record Grant(long id, String privilege, String objectType, String catalog, String schema,
                        String table, String column, boolean withGrantOption, boolean cascadeRevoke,
                        String grantedBy, Instant grantedAt, Long parentGrantId) {
        public Grant {
            if (id <= 0 || !PRIVILEGES.contains(privilege) || !OBJECT_TYPES.contains(objectType)
                    || grantedAt == null || parentGrantId != null && (parentGrantId <= 0 || parentGrantId >= id)) {
                throw new IllegalArgumentException("Invalid original ACL grant");
            }
            requireOptionalText(catalog, MAX_TEXT);
            requireOptionalText(schema, MAX_TEXT);
            requireOptionalText(table, MAX_TEXT);
            requireOptionalText(column, MAX_TEXT);
            requireOptionalText(grantedBy, MAX_TEXT);
        }

        boolean implies(String required) {
            return privilege.equals(required) || privilege.equals("OWNER")
                    || privilege.equals("ALL") && !required.equals("OWNER");
        }

        boolean namespaceGrant() {
            return (column == null || column.equals("*"))
                    && Set.of("CATALOG", "SCHEMA", "TABLE").contains(objectType);
        }

        boolean coversScope(String targetCatalog, String targetSchema, String targetTable) {
            if (!namespaceGrant()) return false;
            return matchesOrWild(catalog, targetCatalog)
                    && matchesOrWild(schema, targetSchema)
                    && matchesOrWild(table, targetTable);
        }

        boolean coversFileSpace(FileObject kind, String targetCatalog, String targetSchema,
                String targetName) {
            if (column != null && !"*".equals(column)) return false;
            if ("STORAGE_PROFILE".equalsIgnoreCase(objectType)) return false;
            boolean fileSpace = kind.name().equalsIgnoreCase(objectType);
            boolean namespace = "SCHEMA".equalsIgnoreCase(objectType)
                    || "CATALOG".equalsIgnoreCase(objectType);
            if (!fileSpace && !namespace) return false;
            return matchesOrWild(catalog, targetCatalog)
                    && matchesOrWild(schema, targetSchema)
                    && matchesOrWild(table, targetName);
        }

        boolean coversStorageProfile(String profileName) {
            return "STORAGE_PROFILE".equalsIgnoreCase(objectType)
                    && catalog != null
                    && ("*".equals(catalog) || catalog.equals(profileName))
                    && schema == null && table == null && column == null;
        }
    }

    public record RoleGrants(String role, List<Grant> grants) {
        public RoleGrants {
            requireText(role, "role", MAX_TEXT);
            grants = List.copyOf(Objects.requireNonNull(grants, "grants"));
            long previous = 0;
            for (Grant grant : grants) {
                if (grant.id() <= previous) throw new IllegalArgumentException("Unsorted role grants");
                previous = grant.id();
            }
        }
    }

    public record Catalog(String name, String incarnation, long revision, String descriptorSha256,
                          String provider, String catalogType, String catalogState, String deploymentUse,
                          List<String> allowedTenants) {
        public Catalog {
            requireText(name, "name", MAX_CATALOG_TEXT);
            requireText(incarnation, "incarnation", MAX_CATALOG_TEXT);
            requireText(provider, "provider", MAX_CATALOG_TEXT);
            if (revision <= 0) throw new IllegalArgumentException("Invalid catalog revision");
            SourceCatalogIntentCodec.digestBytes(descriptorSha256);
            if (!CATALOG_TYPES.contains(catalogType) || !CATALOG_STATES.contains(catalogState)
                    || !DEPLOYMENT_USES.contains(deploymentUse)) {
                throw new IllegalArgumentException("Invalid catalog classification");
            }
            allowedTenants = List.copyOf(Objects.requireNonNull(allowedTenants, "allowedTenants"));
            requireSortedUnique(allowedTenants, MAX_CATALOG_TEXT, MAX_ROSTER);
        }
    }

    /** Complete verified observation used by metadata entry paths. */
    public record Observation(String tenant, String principal, long authorizationRevision, long appliedRevision,
                              Instant observedAt, Instant expiresAt, boolean tenantActive,
                              List<String> allowedCatalogs, List<String> allowedSchemas,
                              String membershipRole, List<String> directRoles,
                              MetadataGrants grants, List<Catalog> catalogs,
                              boolean checked, boolean authorized) {
        public Observation {
            requireText(tenant, "tenant", MAX_TEXT);
            requireText(principal, "principal", MAX_TEXT);
            if (authorizationRevision <= 0 || appliedRevision <= 0 || observedAt == null || expiresAt == null
                    || !tenantActive) {
                throw new IllegalArgumentException("Invalid effective ACL observation identity");
            }
            allowedCatalogs = List.copyOf(Objects.requireNonNull(allowedCatalogs, "allowedCatalogs"));
            allowedSchemas = List.copyOf(Objects.requireNonNull(allowedSchemas, "allowedSchemas"));
            requireSortedUnique(allowedCatalogs, MAX_TEXT, MAX_ROSTER);
            requireSortedUnique(allowedSchemas, MAX_TEXT, MAX_ROSTER);
            requireText(membershipRole, "membershipRole", MAX_TEXT);
            directRoles = List.copyOf(Objects.requireNonNull(directRoles, "directRoles"));
            if (directRoles.isEmpty()) throw new IllegalArgumentException("Missing direct roles");
            requireSortedUnique(directRoles, MAX_TEXT, MAX_ROSTER);
            var roleGrants = grants.roles();
            if (roleGrants.size() != directRoles.size()) {
                throw new IllegalArgumentException("Incomplete role grants");
            }
            Set<String> roles = new HashSet<>();
            Set<Long> ids = new HashSet<>();
            for (int i = 0; i < directRoles.size(); i++) {
                RoleGrants role = roleGrants.get(i);
                if (!roles.add(role.role()) || !role.role().equals(directRoles.get(i))) {
                    throw new IllegalArgumentException("Role grant roster differs from direct roles");
                }
                for (Grant grant : role.grants()) {
                    if (!ids.add(grant.id())) throw new IllegalArgumentException("Duplicate grant id");
                }
            }
            catalogs = List.copyOf(Objects.requireNonNull(catalogs, "catalogs"));
            Set<String> names = new HashSet<>();
            String previous = null;
            for (Catalog catalog : catalogs) {
                if (!names.add(catalog.name())
                        || previous != null && utf8Compare(previous, catalog.name()) >= 0) {
                    throw new IllegalArgumentException("Noncanonical catalog roster");
                }
                previous = catalog.name();
            }
            if (authorized && !checked) throw new IllegalArgumentException("Unchecked authorization result");
        }

        /** Exact tenant-visible serving catalog identity for one name. */
        public Optional<Catalog> findCatalog(String name) {
            if (name == null) return Optional.empty();
            int low = 0;
            int high = catalogs.size();
            while (low < high) {
                int mid = (low + high) >>> 1;
                Catalog candidate = catalogs.get(mid);
                int order = utf8Compare(candidate.name(), name);
                if (order == 0) return candidate.name().equals(name) ? Optional.of(candidate) : Optional.empty();
                if (order < 0) low = mid + 1;
                else high = mid;
            }
            return Optional.empty();
        }

        /** True when the catalog is current, serving and allowed for this tenant. */
        public boolean catalogVisibleToTenant(String catalog) {
            return findCatalog(catalog).map(c ->
                    (c.allowedTenants().isEmpty() || c.allowedTenants().contains(tenant))
                            && (allowedCatalogs.isEmpty() || allowedCatalogs.contains(catalog))
                            && c.deploymentUse().equals("SERVING")).orElse(false);
        }

        /** Exact metadata privilege decision using the server-verified grant snapshot. */
        public boolean authorized(Privilege privilege, String catalog, String schema, String table) {
            if (privilege == null) return false;
            boolean shape = switch (privilege) {
                case SELECT -> table == null || schema != null;
                case SHOW_SCHEMAS -> schema == null && table == null;
                case SHOW_TABLES -> schema != null && table == null;
                case SHOW_COLUMNS -> schema != null && table != null;
            };
            return shape && authorizedScope(privilege.wire(), catalog, schema, table);
        }

        /** Table-scoped grants are evaluated locally on the full verified roster, never as wire read checks. */
        public boolean canCreateTable(String catalog, String schema, String table) {
            return schema != null && table != null && authorizedScope("CREATE_TABLE", catalog, schema, table);
        }

        /** External registrations bind separate identities and require a schema-wide grant. */
        public boolean canChangeRegistration(String catalog, String schema, boolean register) {
            return validTarget(schema) && authorizedScope(register ? "CREATE_TABLE" : "ALTER", catalog, schema, null)
                    && findCatalog(catalog).filter(c -> c.catalogType().equals("CONNECTOR")
                            && c.catalogState().equals("ACTIVE") && c.provider().equals("lance")).isPresent();
        }

        /** A name grant cannot follow a different table UUID into a reused name. */
        public boolean canManage(ManagedDdl action, String catalog, String schema) {
            if (action == null || !validTarget(schema) || !validTarget(catalog)
                    || !authorizedScope(action.name(), catalog, schema, null)) {
                return false;
            }
            if (action == ManagedDdl.CREATE_SCHEMA && !grants.covers(action.name(), catalog, null, null)) {
                return false;
            }
            return findCatalog(catalog).filter(c -> c.catalogType().equals("CONNECTOR")
                    && c.catalogState().equals("ACTIVE")
                    && (c.provider().equals("iceberg")
                            || c.provider().equals("lance")
                                    && (action == ManagedDdl.CREATE_TABLE || action == ManagedDdl.CREATE_SCHEMA
                                        || action == ManagedDdl.DROP_SCHEMA || action == ManagedDdl.DROP
                                        || action == ManagedDdl.RENAME_TABLE)
                            || c.provider().equals("paimon")
                                    && (action == ManagedDdl.CREATE_TABLE || action == ManagedDdl.ALTER
                                        || action == ManagedDdl.DROP || action == ManagedDdl.RENAME_TABLE))).isPresent();
        }

        /** A name-only grant cannot follow replacement of an Iceberg table UUID. */
        public boolean canInsertAllTables(String catalog, String schema) {
            return schema != null && authorizedScope("INSERT", catalog, schema, null);
        }

        /** A grant bound only to an old table name cannot authorize a replacement UUID. */
        public boolean canAlterAllTables(String catalog, String schema) {
            return schema != null && authorizedScope("ALTER", catalog, schema, null);
        }

        /** A name-only grant must not follow a reused table UUID. The caller also verifies its exact native read pin. */
        public boolean canPaimonMutationActions(String catalog, String schema,
                org.pangrova.protocol.catalog.PaimonMutationActions actions) {
            if (schema == null || actions == null) return false;
            return authorizedScope("SELECT", catalog, schema, null)
                    && (!actions.includes(org.pangrova.protocol.catalog.PaimonMutationActions.INSERT)
                            || authorizedScope("INSERT", catalog, schema, null))
                    && (!actions.includes(org.pangrova.protocol.catalog.PaimonMutationActions.UPDATE)
                            || authorizedScope("UPDATE", catalog, schema, null))
                    && (!actions.includes(org.pangrova.protocol.catalog.PaimonMutationActions.DELETE)
                            || authorizedScope("DELETE", catalog, schema, null));
        }

        public boolean canAlterTable(String catalog, String schema, String table) {
            return schema != null && table != null && authorizedScope("ALTER", catalog, schema, table);
        }

        private boolean authorizedScope(String privilege, String catalog, String schema, String table) {
            if (!validTarget(catalog) || schema != null && !validTarget(schema)
                    || table != null && !validTarget(table) || !tenantActive || !catalogVisibleToTenant(catalog)) {
                return false;
            }
            if (schema != null && !allowedSchemas.isEmpty() && !allowedSchemas.contains(schema)) return false;
            return grants.covers(privilege, catalog, schema, table);
        }

        /** Exact FILE/Stage/storage-profile decision using the server-verified grant snapshot. */
        public boolean authorizedFile(FileCheck check) {
            Objects.requireNonNull(check, "check");
            if (!tenantActive) return false;
            if (check.object() == FileObject.STORAGE_PROFILE) {
                return authorizedStorageProfile(check.privilege(), check.name());
            }
            if (!allowedCatalogs.isEmpty() && !allowedCatalogs.contains(check.catalog())) return false;
            if (!allowedSchemas.isEmpty() && !allowedSchemas.contains(check.schema())) return false;
            for (RoleGrants role : grants.roles()) {
                for (Grant grant : role.grants()) {
                    if (grant.implies(check.privilege())
                            && grant.coversFileSpace(check.object(), check.catalog(), check.schema(),
                                    check.name())) {
                        return true;
                    }
                }
            }
            return false;
        }

        private boolean authorizedStorageProfile(String privilege, String profileName) {
            for (RoleGrants role : grants.roles()) {
                for (Grant grant : role.grants()) {
                    if (grant.coversStorageProfile(profileName)
                            && (grant.implies(privilege)
                                || ("VIEW_STORAGE_PROFILE".equals(privilege)
                                    && "MANAGE_STORAGE_PROFILE".equals(grant.privilege())))) {
                        return true;
                    }
                }
            }
            return false;
        }

        /** Catalogs visible to this tenant and authorized for catalog SELECT access. */
        public List<String> visibleCatalogNames() {
            return catalogs.stream().map(Catalog::name)
                    .filter(name -> authorized(Privilege.SELECT, name, null, null))
                    .toList();
        }

        /** Creation cannot depend on a descriptor that does not yet exist. */
        public boolean canCreateCatalog(String name) {
            return catalogGrant(name, "CREATE_CATALOG");
        }

        public boolean canDropCatalog(String name) {
            return catalogGrant(name, "DROP_CATALOG") && findCatalog(name).isPresent();
        }

        public boolean canAlterCatalog(String name) {
            return catalogGrant(name, "ALTER_CATALOG") && findCatalog(name).isPresent();
        }

        private boolean catalogGrant(String name, String action) {
            if (name == null || name.isBlank()) return false;
            return grants.roles().stream().flatMap(role -> role.grants().stream())
                    .anyMatch(grant -> "CATALOG".equals(grant.objectType()) && grant.implies(action)
                            && grant.coversScope(name, null, null));
        }

        public boolean canAccessCatalog(String catalog) {
            return authorized(Privilege.SELECT, catalog, null, null);
        }

        public boolean canAccessSchema(String catalog, String schema) {
            return schema != null && authorized(Privilege.SELECT, catalog, schema, null);
        }

        public boolean canShowSchemas(String catalog) {
            return authorized(Privilege.SHOW_SCHEMAS, catalog, null, null);
        }

        public boolean canShowTables(String catalog, String schema) {
            return schema != null && authorized(Privilege.SHOW_TABLES, catalog, schema, null);
        }

        /** A filtered listing must not combine table decisions from different grants or deployments. */
        public boolean confirmsTableListing(Observation original, String catalog, String schema) {
            return checked && authorized && canShowTables(catalog, schema)
                    && tenant.equals(original.tenant) && principal.equals(original.principal)
                    && authorizationRevision == original.authorizationRevision
                    && appliedRevision >= original.appliedRevision
                    && membershipRole.equals(original.membershipRole)
                    && allowedSchemas.equals(original.allowedSchemas) && allowedCatalogs.equals(original.allowedCatalogs)
                    && grants.roles().equals(original.grants.roles())
                    && findCatalog(catalog).equals(original.findCatalog(catalog));
        }

        public boolean canShowColumns(String catalog, String schema, String table) {
            return schema != null && table != null
                    && authorized(Privilege.SHOW_COLUMNS, catalog, schema, table);
        }

        public boolean canSelectTable(String catalog, String schema, String table) {
            return schema != null && table != null && authorized(Privilege.SELECT, catalog, schema, table);
        }

        /** A table-name grant cannot authorize the new occupant of a reused name. */
        public boolean canSelectAllTables(String catalog, String schema) {
            return schema != null && authorizedScope("SELECT", catalog, schema, null);
        }

        /** Server-side single-target decision must not contradict its own verified grant snapshot. */
        void requireConsistent(Check check) {
            if (checked != (check != null)) throw new IllegalArgumentException("Changed ACL check presence");
            if (check != null && authorized
                    && !authorized(check.privilege(), check.catalog(), check.schema(), check.table())) {
                throw new IllegalArgumentException("Server authorization contradicts effective ACL grants");
            }
            if (check == null && authorized) throw new IllegalArgumentException("Unexpected unchecked grant");
        }

        /** Server-side FILE/Stage/storage-profile decision must match the same verified grant snapshot. */
        void requireConsistent(FileCheck check) {
            if (checked != (check != null)) throw new IllegalArgumentException("Changed ACL check presence");
            if (check != null && authorized && !authorizedFile(check)) {
                throw new IllegalArgumentException("Server authorization contradicts effective ACL grants");
            }
            if (check == null && authorized) throw new IllegalArgumentException("Unexpected unchecked grant");
        }
    }

    static Observation decode(SourceCatalogAclObservation value, String tenant, String principal,
                              Check check) {
        return decode(value, tenant, principal, check, null);
    }

    static Observation decodeFile(SourceCatalogAclObservation value, String expectedTenant,
                                  String principal, FileCheck check) {
        return decode(value, expectedTenant, principal, null, check);
    }

    private static Observation decode(SourceCatalogAclObservation value, String expectedTenant,
                                      String principal, Check metadataCheck, FileCheck fileCheck) {
        if (metadataCheck != null && fileCheck != null) {
            throw new IllegalArgumentException("Ambiguous ACL check");
        }
        requireSortedUnique(value.getAllowedCatalogsList(), MAX_TEXT, MAX_ROSTER);
        requireSortedUnique(value.getAllowedSchemasList(), MAX_TEXT, MAX_ROSTER);
        var directRoles = List.copyOf(value.getDirectRolesList());
        var roleGrants = new ArrayList<RoleGrants>(value.getRoleGrantsCount());
        for (SourceCatalogAclRole role : value.getRoleGrantsList()) {
            var grants = new ArrayList<Grant>(role.getGrantsCount());
            for (SourceCatalogAclGrant grant : role.getGrantsList()) {
                if (!grant.hasGrantedAt()) throw new IllegalArgumentException("Missing grant time");
                grants.add(new Grant(grant.getId(), grant.getPrivilege(), grant.getObjectType(),
                        grant.hasCatalog() ? grant.getCatalog() : null,
                        grant.hasSchema() ? grant.getSchema() : null,
                        grant.hasTable() ? grant.getTable() : null,
                        grant.hasColumn() ? grant.getColumn() : null,
                        grant.getWithGrantOption(), grant.getCascadeRevoke(),
                        grant.hasGrantedBy() ? grant.getGrantedBy() : null,
                        MetaWireCodec.decodeInstant(grant.getGrantedAt()),
                        grant.hasParentGrantId() ? grant.getParentGrantId() : null));
            }
            roleGrants.add(new RoleGrants(role.getRole(), grants));
        }
        var catalogs = new ArrayList<Catalog>(value.getCatalogsCount());
        for (SourceCatalogAclCatalog catalog : value.getCatalogsList()) {
            ByteString digest = catalog.getDescriptorSha256();
            if (digest.size() != 32) throw new IllegalArgumentException("Malformed catalog descriptor digest");
            String hex = java.util.HexFormat.of().formatHex(digest.toByteArray());
            SourceCatalogIntentCodec.digestBytes(hex);
            catalogs.add(new Catalog(catalog.getCatalogName(), catalog.getCatalogIncarnation(),
                    catalog.getDescriptorRevision(), hex, catalog.getProvider(), catalog.getCatalogType(),
                    catalog.getCatalogState(), catalog.getDeploymentUse(),
                    catalog.getAllowedTenantsList()));
        }
        if ((expectedTenant != null && !value.getTenant().equals(expectedTenant))
                || value.getTenant().isEmpty()
                || !value.getPrincipal().equals(principal)
                || !value.hasObservationExpiresAt() || !value.hasObservedAt()) {
            throw new IllegalArgumentException("Changed ACL observation identity");
        }
        Instant observed = MetaWireCodec.decodeInstant(value.getObservedAt());
        Instant expires = MetaWireCodec.decodeInstant(value.getObservationExpiresAt());
        var observation = new Observation(value.getTenant(), value.getPrincipal(),
                value.getAuthorizationRevision(), value.getApplied().getIndex(), observed, expires,
                value.getTenantActive(), value.getAllowedCatalogsList(), value.getAllowedSchemasList(),
                value.getMembershipRole(), directRoles, new MetadataGrants(roleGrants), catalogs,
                value.getChecked(), value.getAuthorized());
        if (metadataCheck != null) {
            observation.requireConsistent(metadataCheck);
        } else if (fileCheck != null) {
            observation.requireConsistent(fileCheck);
        } else {
            observation.requireConsistent((Check) null);
        }
        return observation;
    }

    static void requireText(String value, String name, int maxBytes) {
        if (!validText(value, maxBytes)) throw new IllegalArgumentException("Invalid " + name);
    }

    private static boolean validText(String value, int maxBytes) {
        return value != null && !value.isBlank() && value.indexOf('\0') < 0
                && value.getBytes(StandardCharsets.UTF_8).length <= maxBytes;
    }

    static void requireTarget(String value, String name) {
        if (!validTarget(value)) throw new IllegalArgumentException("Invalid ACL target " + name);
    }

    private static boolean validTarget(String value) {
        return validText(value, MAX_TEXT) && !value.equals("*");
    }

    static void requireOptionalText(String value, int maxBytes) {
        if (value != null && (value.getBytes(StandardCharsets.UTF_8).length > maxBytes
                || value.indexOf('\0') >= 0)) {
            throw new IllegalArgumentException("Invalid optional ACL text");
        }
    }

    static void requireSortedUnique(List<String> values, int maxBytes, int maxCount) {
        if (values.size() > maxCount) throw new IllegalArgumentException("ACL roster exceeds its bound");
        String previous = null;
        for (String value : values) {
            requireText(value, "roster value", maxBytes);
            if (previous != null && utf8Compare(previous, value) >= 0) {
                throw new IllegalArgumentException("Noncanonical ACL roster");
            }
            previous = value;
        }
    }

    private static boolean matchesOrWild(String pattern, String value) {
        if (pattern == null || pattern.equals("*")) return true;
        return pattern.equals(value);
    }

    private static int utf8Compare(String left, String right) {
        return java.util.Arrays.compareUnsigned(left.getBytes(StandardCharsets.UTF_8),
                right.getBytes(StandardCharsets.UTF_8));
    }

    static RuntimeException invalid() {
        return Status.DATA_LOSS.withDescription("Invalid effective catalog ACL observation").asRuntimeException();
    }
}
