package org.pangrova.server.coordinator.bootstrap;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.ReadUnavailable;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.VisibleNamespaces;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.VisibleTables;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetadataCatalogListRequest;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogAclView;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.semantic.api.identity.SemanticViewId;
import org.pangrova.semantic.api.version.SemanticViewAccess;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Effective catalog/ACL metadata authority for explicit Meta mode. Every read
 * uses one fresh typed SourceAuthority observation on the selected mTLS
 * channel with the authenticated session tenant/principal; no local catalog
 * projection or PostgreSQL policy is a fallback.
 */
@Internal
final class CoordinatorMetaCatalogAuthority implements CatalogMetadataAuthority {
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_CALL_TIMEOUT = Duration.ofSeconds(10);

    private final Supplier<CoordinatorMetaRuntime> selected;
    private final Optional<MetaExternalLanceRead> externalLance;
    private final Optional<MetaPaimonRead> paimon;
    private final Optional<MetaProtectedLanceRead> protectedLance;

    Optional<MetaProtectedLanceRead> protectedLance() {
        return protectedLance;
    }

    Optional<MetaPaimonRead> paimon() {
        return paimon;
    }

    Optional<MetaExternalLanceRead> externalLance() {
        return externalLance;
    }

    CoordinatorMetaCatalogAuthority(CoordinatorMetaRuntime runtime) {
        this(() -> runtime);
        Objects.requireNonNull(runtime, "runtime");
    }

    CoordinatorMetaCatalogAuthority(Supplier<CoordinatorMetaRuntime> selected) {
        this(selected, Optional.empty());
    }

    CoordinatorMetaCatalogAuthority(Supplier<CoordinatorMetaRuntime> selected,
            Optional<MetaExternalLanceRead> externalLance) {
        this(selected, externalLance, Optional.empty());
    }

    CoordinatorMetaCatalogAuthority(Supplier<CoordinatorMetaRuntime> selected,
            Optional<MetaExternalLanceRead> externalLance, Optional<MetaPaimonRead> paimon) {
        this(selected, externalLance, paimon, Optional.empty());
    }

    CoordinatorMetaCatalogAuthority(Supplier<CoordinatorMetaRuntime> selected,
            Optional<MetaExternalLanceRead> externalLance, Optional<MetaPaimonRead> paimon,
            Optional<MetaProtectedLanceRead> protectedLance) {
        this.protectedLance = Objects.requireNonNull(protectedLance);
        this.paimon = Objects.requireNonNull(paimon);
        this.externalLance = Objects.requireNonNull(externalLance);
        this.selected = Objects.requireNonNull(selected, "selected");
    }

    MetaPrivilegeAdministration privilegeAdministration(org.pangrova.query.dispatch.StatementExecutionContext context) {
        return new MetaPrivilegeAdministration(selected, context);
    }

    MetaTenantAdministration tenantAdministration() {
        return new MetaTenantAdministration(selected);
    }

    /** The security SPI has no session tenant. Meta resolves membership on the same ACL cut. */
    Access read(UserIdentity user) {
        return read(user, Optional.empty());
    }

    void requireModel(UserIdentity user, String name, boolean manage) {
        CoordinatorMetaRuntime runtime = selected.get();
        if (runtime == null) throw new CatalogBackendException("Meta model authority is not initialized");
        try {
            new MetaEmbeddingRegistry(runtime).authorize(name, user, manage);
        } catch (org.pangrova.ai.control.exception.EmbeddingRegistryAccessDeniedException denied) {
            throw new AccessDeniedException("Model access requires an explicit MODEL grant");
        }
    }

    boolean authorized(UserIdentity user, SourceCatalogAclView.Check check) {
        return read(user, Optional.of(check)).evaluate(SourceCatalogAclView.Observation::authorized);
    }

    private Access read(UserIdentity user, Optional<SourceCatalogAclView.Check> check) {
        if (user == null || user.principal() == null || user.principal().isBlank()) {
            throw new AccessDeniedException("Authenticated principal is required for catalog metadata");
        }
        return load(Optional.empty(), user.principal(), user.attributes().get("tenant_id"), check);
    }

    @Override
    public Access read(String tenantId, String principal) {
        if (tenantId == null || tenantId.isBlank() || principal == null || principal.isBlank()) {
            throw new AccessDeniedException(
                    "Authenticated tenant and principal are required for catalog metadata");
        }
        return load(Optional.of(tenantId), principal, tenantId);
    }

    void requireSourceReference(UserIdentity user, String tenant, String catalog, String schema, String table) {
        if (user == null || user.principal() == null || user.principal().isBlank()
                || tenant == null || tenant.isBlank()
                || !tenant.equals(user.attributes().getOrDefault("tenant_id", tenant))) {
            throw new AccessDeniedException("An authenticated source tenant is required");
        }
        var target = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, catalog, schema, table);
        var access = load(Optional.of(tenant), user.principal(), tenant, Optional.of(target));
        if (!access.evaluate(acl -> acl.authorized() && acl.canSelectTable(catalog, schema, table))) {
            throw new AuthorizationDeniedException("Missing SELECT on the referenced source");
        }
        access.requireLive();
    }

    Access compactionAccess(String tenant, String principal, String catalog, String schema, String table) {
        if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank()) {
            throw new AccessDeniedException("Compaction requires an authenticated tenant and principal");
        }
        var target = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, catalog, schema, table);
        var access = load(Optional.of(tenant), principal, tenant, Optional.of(target));
        if (!access.evaluate(acl -> acl.authorized() && acl.canAlterTable(catalog, schema, table))) {
            throw new AccessDeniedException("Compaction requires SELECT and ALTER on the same table");
        }
        return access;
    }

    /** Select a target-only ACL. A SHOW grant does not imply SELECT on any of its schemas. */
    Access listingAccess(UserIdentity user, String tenant, String catalog, Optional<String> schema) {
        if (user == null || user.principal() == null || user.principal().isBlank()
                || tenant == null || tenant.isBlank() || catalog == null || catalog.isBlank()) {
            throw new AccessDeniedException("Catalog listing requires a tenant, principal and catalog");
        }
        String claim = user.attributes().get("tenant_id");
        if (claim != null && !claim.equals(tenant)) {
            throw new AccessDeniedException("Catalog listing requires the authenticated tenant");
        }
        var privilege = schema.isPresent() ? SourceCatalogAclView.Privilege.SHOW_TABLES
                : SourceCatalogAclView.Privilege.SHOW_SCHEMAS;
        var check = new SourceCatalogAclView.Check(privilege, catalog, schema.orElse(null), null);
        var access = load(Optional.of(tenant), user.principal(), tenant, Optional.of(check));
        if (!access.evaluate(SourceCatalogAclView.Observation::authorized) || !schema
                .map(name -> access.canShowTables(catalog, name)).orElseGet(() -> access.canShowSchemas(catalog))) {
            throw new AccessDeniedException(privilege + " privilege required");
        }
        return access;
    }

    /** Resolve just the selected catalog. Unversioned grants must cover the schema. */
    void requireInsert(UserIdentity user, String catalog, String schema) {
        if (user == null || user.principal() == null || user.principal().isBlank()) {
            throw new AuthorizationDeniedException("Authenticated INSERT principal required");
        }
        var access = load(Optional.empty(), user.principal(), user.attributes().get("tenant_id"));
        if (!access.evaluate(acl -> acl.canInsertAllTables(catalog, schema))) {
            throw new AuthorizationDeniedException("Missing managed INSERT permission");
        }
    }

    void requirePaimonAction(UserIdentity user, MetaPaimonMutationPolicy policy) {
        var target = policy.target();
        var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT,
                target.catalog(), target.schema(), null);
        read(user, Optional.of(check)).requirePaimonMutationPlanning(policy);
    }

    Access insertAccess(UserIdentity user, String tenant, String catalog, String schema) {
        var access = managedTableAccess(user, tenant, catalog, schema, true);
        if (!access.evaluate(acl -> acl.canInsertAllTables(catalog, schema))) {
            throw new AuthorizationDeniedException("Missing managed INSERT permission");
        }
        return access;
    }

    Access qualityAccess(UserIdentity user, String tenant, String catalog, String schema, boolean mutation) {
        return managedTableAccess(user, tenant, catalog, schema, mutation);
    }

    /** A lease-fenced maintenance observation, not a synthesized SQL user or cached ACL. */
    Access committedIndexAccess(org.pangrova.metastore.client.IndexCommitWork.Holder held) {
        var check=new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT,held.catalog(),held.schema(),null);
        var access=load(Optional.of(held.tenant()),held.principal(),held.tenant(),Optional.of(check));
        if (!access.evaluate(acl -> acl.authorized() && acl.canAlterAllTables(held.catalog(),held.schema())))
            throw new AuthorizationDeniedException("Committed index declaration no longer has ALTER and SELECT");
        return access;
    }
    CoordinatorMetaRuntime indexWorkRuntime() {
        return Objects.requireNonNull(selected.get(), "Meta index work runtime missing");
    }

    Access managedTableAccess(UserIdentity user, String tenant, String catalog, String schema, boolean mutation) {
        if (user == null || user.principal() == null || user.principal().isBlank()
                || tenant == null || tenant.isBlank()) {
            throw new AccessDeniedException("Managed tables require an authenticated principal and tenant");
        }
        String claim = user.attributes().get("tenant_id");
        if (claim != null && !claim.equals(tenant)) {
            throw new AccessDeniedException("Managed table tenant differs from the authenticated tenant");
        }
        var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SELECT, catalog, schema, null);
        var access = load(Optional.of(tenant), user.principal(), tenant, Optional.of(check));
        if (!access.evaluate(acl -> acl.authorized()
                && (!mutation || acl.canAlterAllTables(catalog, schema)))) {
            throw new AuthorizationDeniedException("Missing managed table metadata privileges");
        }
        return access;
    }

    /** One complete grant roster for the target and all source references of this statement. */
    SemanticStatement semanticAccess(UserIdentity user, String tenantId) {
        if (user == null || user.principal() == null || user.principal().isBlank()
                || tenantId == null || tenantId.isBlank()) {
            throw new AccessDeniedException("Semantic Views require an authenticated tenant and principal");
        }
        String claim = user.attributes().get("tenant_id");
        if (claim != null && !claim.equals(tenantId)) {
            throw new AccessDeniedException("Authenticated tenant differs from the Semantic View tenant");
        }
        return new SemanticStatement(user, load(Optional.of(tenantId), user.principal(), tenantId));
    }

    record SemanticStatement(UserIdentity actor, Access access) implements SemanticViewAccess {
        long revision() { return access.revision(); }
        Instant deadline() { return access.deadline(); }
        MetaCallDeadline workflow() { return access.workflow(); }

        @Override
        public void requireActor(UserIdentity user, String tenantId) {
            if (!actor.equals(user) || !access.tenant().equals(tenantId)) {
                throw new AccessDeniedException("Semantic View identity differs from the selected statement");
            }
        }

        @Override
        public void checkCreate(UserIdentity user, SemanticViewId view) {
            requireActor(user, view.tenantId());
            require(access.evaluate(acl -> acl.canCreateTable(
                    view.catalogName(), view.schemaName(), view.viewName())), "CREATE_TABLE");
        }

        @Override
        public void checkPublish(UserIdentity user, SemanticViewId view) {
            requireActor(user, view.tenantId());
            require(access.evaluate(acl -> acl.canAlterTable(
                    view.catalogName(), view.schemaName(), view.viewName())), "ALTER");
        }

        @Override
        public void checkSource(UserIdentity user, String tenantId, QualifiedTableName source) {
            requireActor(user, tenantId);
            require(access.canSelectTable(source.catalog(), source.schema(), source.table()), "SELECT");
        }

        @Override
        public void checkShow(UserIdentity user, String tenantId, String catalog, String schema) {
            requireActor(user, tenantId);
            require(access.canAccessSchema(catalog, schema), "schema SELECT");
            require(access.canShowTables(catalog, schema), "SHOW_TABLES");
        }

        private static void require(boolean allowed, String privilege) {
            if (!allowed) throw new AuthorizationDeniedException("Semantic View requires " + privilege);
        }
    }

    Access requireCreate(UserIdentity user, String name) {
        var access = read(user);
        if (!access.evaluate(acl -> acl.canCreateCatalog(name))) {
            throw new AuthorizationDeniedException("Catalog creation requires CREATE_CATALOG");
        }
        return access;
    }

    Access requireDrop(UserIdentity user, String name) {
        var access = read(user);
        if (!access.evaluate(acl -> acl.canDropCatalog(name))) {
            throw new AuthorizationDeniedException("Catalog removal requires DROP_CATALOG");
        }
        return access;
    }

    Access requireAlter(UserIdentity user, String name) {
        if (user == null || user.principal() == null || user.principal().isBlank()) {
            throw new AccessDeniedException("Catalog alteration requires an authenticated principal");
        }
        var access = load(Optional.empty(), user.principal(), user.attributes().get("tenant_id"));
        if (!access.evaluate(acl -> acl.canAlterCatalog(name))) {
            throw new AccessDeniedException("Catalog alteration requires ALTER_CATALOG");
        }
        return access;
    }

    private Access load(Optional<String> tenant, String principal, String claim) {
        return load(tenant, principal, claim, Optional.empty());
    }

    private Access load(Optional<String> tenant, String principal, String claim,
            Optional<SourceCatalogAclView.Check> check) {
        final CoordinatorMetaRuntime runtime = selected.get();
        if (runtime == null) {
            throw new CatalogBackendException("Meta catalog ACL authority is not initialized");
        }
        Instant deadline = Instant.now().plus(CALL_TIMEOUT).truncatedTo(ChronoUnit.MICROS);
        MetaCallDeadline workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        try {
            runtime.requireConfirmedReady(workflow);
        } catch (RuntimeException unavailable) {
            throw new CatalogBackendException("Meta catalog ACL authority requires live Coordinator readiness",
                    unavailable);
        }
        final SourceCatalogAuthorityClient client;
        try {
            client = runtime.sourceCatalogAuthority();
        } catch (RuntimeException unavailable) {
            throw new CatalogBackendException("Meta catalog ACL authority is unavailable", unavailable);
        }
        try {
            var result = tenant.isPresent()
                    ? client.readCatalogAcl(tenant.orElseThrow(), principal, check,
                            OptionalLong.empty(), deadline, workflow)
                    : client.readPrincipalCatalogAcl(principal, check, deadline, workflow);
            if (result instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl verified) {
                var access = new Access(runtime, verified, workflow);
                if (claim != null && !claim.equals(verified.observation().tenant())) {
                    throw new AccessDeniedException("Authenticated tenant differs from the active membership");
                }
                return access;
            }
            var unavailable = (SourceCatalogAuthorityClient.Unavailable) result;
            if (unavailable.reason() == Reason.PERMISSION_DENIED) {
                throw new AccessDeniedException("Meta catalog ACL authority denied this identity");
            }
            throw new CatalogBackendException(
                    "Meta catalog ACL authority is unavailable: " + unavailable.reason());
        } catch (StatusRuntimeException rpc) {
            Status.Code code = rpc.getStatus().getCode();
            if (code == Status.Code.PERMISSION_DENIED || code == Status.Code.UNAUTHENTICATED) {
                throw new AccessDeniedException("Meta catalog ACL authority denied this identity");
            }
            throw new CatalogBackendException("Meta catalog ACL authority is unavailable", rpc);
        } catch (IllegalStateException failure) {
            throw new CatalogBackendException("Meta catalog ACL authority is unavailable", failure);
        }
    }

    private static CatalogSnapshot snapshot(SourceCatalogAclView.Catalog catalog) {
        return new CatalogSnapshot(catalog.name(), catalog.incarnation(), catalog.revision(),
                catalog.descriptorSha256(), catalog.provider(), catalog.catalogType(),
                catalog.catalogState(), catalog.deploymentUse(),
                Set.copyOf(catalog.allowedTenants()));
    }

    static final class Access implements CatalogAccess {
        CoordinatorMetaRuntime runtime() { return runtime; }
        long revision() { return evaluate(SourceCatalogAclView.Observation::authorizationRevision); }
        Instant deadline() { return evaluate(SourceCatalogAclView.Observation::expiresAt); }
        MetaCallDeadline workflow() { return workflow; }
        String tenant() { return evaluate(SourceCatalogAclView.Observation::tenant); }
        String principal() { return evaluate(SourceCatalogAclView.Observation::principal); }

        void requirePaimonMutationPlanning(MetaPaimonMutationPolicy policy) {
            if (!evaluate(policy::canPlan)) {
                throw new AuthorizationDeniedException("Missing managed Paimon mutation privilege");
            }
        }

        void requirePaimonMutation(MetaPaimonMutationPolicy policy) {
            evaluate(acl -> { policy.requirePrivileges(acl); return true; });
        }

        boolean canChangeRegistration(String catalog, String schema, boolean register) {
            return evaluate(acl -> acl.canChangeRegistration(catalog, schema, register));
        }

        boolean canManage(SourceCatalogAclView.ManagedDdl action, String catalog, String schema) {
            return evaluate(acl -> acl.canManage(action, catalog, schema));
        }

        void requireCurrentTableListing(String catalog, String schema) {
            requireLive();
            var original = verified.observation();
            var check = new SourceCatalogAclView.Check(SourceCatalogAclView.Privilege.SHOW_TABLES, catalog, schema, null);
            try {
                var result = runtime.sourceCatalogAuthority().readCatalogAcl(original.tenant(), original.principal(),
                        Optional.of(check), OptionalLong.of(original.authorizationRevision()), original.expiresAt(), workflow);
                if (result instanceof SourceCatalogAuthorityClient.Unavailable failure) {
                    if (failure.reason() == Reason.PERMISSION_DENIED) {
                        throw new AccessDeniedException("Table listing permission changed");
                    }
                    throw new CatalogBackendException("Cannot confirm table listing: " + failure.reason());
                }
                var current = (SourceCatalogAuthorityClient.VerifiedCatalogAcl) result;
                if (!current.observation().confirmsTableListing(original, catalog, schema)) {
                    throw new AccessDeniedException("Table listing authorization changed");
                }
                current.requireLive();
                requireLive();
            } catch (StatusRuntimeException rpc) {
                if (rpc.getStatus().getCode() == Status.Code.PERMISSION_DENIED
                        || rpc.getStatus().getCode() == Status.Code.UNAUTHENTICATED) {
                    throw new AccessDeniedException("Table listing authorization denied");
                }
                throw new CatalogBackendException("Cannot confirm current table listing", rpc);
            }
        }

        List<String> visibleNames(CatalogSnapshot catalog, Optional<String> schema) {
            requireLive();
            try {
                var actor = verified.observation().principal();
                var client = runtime.managedIcebergCatalogAuthority();
                var result = schema.isPresent()
                        ? client.readList(MetadataCatalogListRequest.visibleTables(VISIBLE_TABLES_SCHEMA,
                                tenant(), actor, catalog.name(), schema.get(), catalog.incarnationId(),
                                catalog.revision(), revision()), deadline(), workflow)
                        : client.readList(MetadataCatalogListRequest.visibleNamespaces(VISIBLE_NAMESPACES_SCHEMA,
                                tenant(), actor, catalog.name(), catalog.incarnationId(),
                                catalog.revision(), revision()), deadline(), workflow);
                if (result instanceof ReadUnavailable error) {
                    if (error.reason() == Reason.PERMISSION_DENIED) {
                        throw new AccessDeniedException("Managed catalog listing denied");
                    }
                    throw new CatalogBackendException("Managed catalog listing unavailable: " + error.reason());
                }
                List<String> names;
                if (schema.isPresent() && result instanceof VisibleTables tables) {
                    workflow.limit(tables.expiresAt());
                    names = tables.names();
                } else if (schema.isEmpty() && result instanceof VisibleNamespaces namespaces) {
                    workflow.limit(namespaces.expiresAt());
                    names = namespaces.names();
                } else {
                    throw new CatalogBackendException("Unexpected catalog projection");
                }
                requireLive();
                return names;
            } catch (StatusRuntimeException rpc) {
                var code = rpc.getStatus().getCode();
                if (code == Status.Code.PERMISSION_DENIED || code == Status.Code.UNAUTHENTICATED) {
                    throw new AccessDeniedException("Managed catalog listing denied");
                }
                throw new CatalogBackendException("Managed catalog listing unavailable", rpc);
            } catch (IllegalStateException unavailable) {
                throw new CatalogBackendException("Managed catalog listing unavailable", unavailable);
            }
        }

        private final CoordinatorMetaRuntime runtime;
        private final SourceCatalogAuthorityClient.VerifiedCatalogAcl verified;
        private final MetaCallDeadline workflow;

        Access(CoordinatorMetaRuntime runtime, SourceCatalogAuthorityClient.VerifiedCatalogAcl verified,
                MetaCallDeadline workflow) {
            this.workflow = workflow;
            this.runtime = runtime;
            this.verified = verified;
            // Draining can start while the server is answering this read.
            requireLive();
        }

        @Override
        public void requireLive() {
            try {
                // Keep the original observation and budget while a selected membership renewal finishes.
                runtime.requireConfirmedReady(workflow);
                verified.requireLive();
            } catch (IllegalStateException | StatusRuntimeException unavailable) {
                throw new CatalogBackendException("Meta catalog ACL authority is no longer live", unavailable);
            }
        }

        private <T> T evaluate(Function<SourceCatalogAclView.Observation, T> decision) {
            requireLive();
            T result = decision.apply(verified.observation());
            requireLive();
            return result;
        }

        @Override
        public List<String> visibleCatalogNames() {
            return evaluate(SourceCatalogAclView.Observation::visibleCatalogNames);
        }

        @Override
        public Optional<CatalogSnapshot> catalog(String name) {
            return evaluate(acl -> name == null ? Optional.empty()
                    : acl.findCatalog(name).map(CoordinatorMetaCatalogAuthority::snapshot));
        }

        @Override
        public boolean canAccessCatalog(String catalog) {
            return evaluate(acl -> catalog != null && acl.canAccessCatalog(catalog));
        }

        @Override
        public boolean canAccessSchema(String catalog, String schema) {
            return evaluate(acl -> catalog != null && schema != null && acl.canAccessSchema(catalog, schema));
        }

        @Override
        public boolean canShowSchemas(String catalog) {
            return evaluate(acl -> catalog != null && acl.canShowSchemas(catalog));
        }

        @Override
        public boolean canShowTables(String catalog, String schema) {
            return evaluate(acl -> catalog != null && schema != null && acl.canShowTables(catalog, schema));
        }

        @Override
        public boolean canShowColumns(String catalog, String schema, String table) {
            return evaluate(acl -> catalog != null && schema != null && table != null
                    && acl.canShowColumns(catalog, schema, table));
        }

        boolean canCompact(String catalog, String schema, String table) {
            return evaluate(acl -> acl.canSelectTable(catalog, schema, table)
                    && acl.canAlterTable(catalog, schema, table));
        }

        boolean canSelectAllTables(String catalog, String schema) {
            return evaluate(acl -> acl.canSelectAllTables(catalog, schema));
        }

        @Override
        public boolean canSelectTable(String catalog, String schema, String table) {
            return evaluate(acl -> catalog != null && schema != null && table != null
                    && acl.canSelectTable(catalog, schema, table));
        }
    }
}
