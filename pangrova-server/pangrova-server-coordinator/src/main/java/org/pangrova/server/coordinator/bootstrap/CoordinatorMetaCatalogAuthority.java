package org.pangrova.server.coordinator.bootstrap;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogAclView;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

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

    private final CoordinatorMetaRuntime runtime;

    CoordinatorMetaCatalogAuthority(CoordinatorMetaRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
    }

    @Override
    public CatalogAccess read(String tenantId, String principal) {
        if (tenantId == null || tenantId.isBlank() || principal == null || principal.isBlank()) {
            throw new AccessDeniedException(
                    "Authenticated tenant and principal are required for catalog metadata");
        }
        try {
            runtime.requireLive();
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
        Instant deadline = Instant.now().plus(CALL_TIMEOUT).truncatedTo(ChronoUnit.MICROS);
        MetaCallDeadline workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        try {
            var result = client.readCatalogAcl(tenantId, principal, Optional.empty(),
                    OptionalLong.empty(), deadline, workflow);
            if (result instanceof SourceCatalogAuthorityClient.VerifiedCatalogAcl verified) {
                verified.requireLive();
                return new Access(verified.observation(), workflow);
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

    private static final class Access implements CatalogAccess {
        private final SourceCatalogAclView.Observation observation;
        private final MetaCallDeadline workflow;

        Access(SourceCatalogAclView.Observation observation, MetaCallDeadline workflow) {
            this.observation = Objects.requireNonNull(observation, "observation");
            this.workflow = Objects.requireNonNull(workflow, "workflow");
        }

        private void requireLive() {
            workflow.requireLive();
        }

        @Override
        public List<String> visibleCatalogNames() {
            requireLive();
            return observation.visibleCatalogNames();
        }

        @Override
        public Optional<CatalogSnapshot> catalog(String name) {
            requireLive();
            if (name == null) return Optional.empty();
            return observation.findCatalog(name).map(CoordinatorMetaCatalogAuthority::snapshot);
        }

        @Override
        public boolean canAccessCatalog(String catalog) {
            requireLive();
            return catalog != null && observation.canAccessCatalog(catalog);
        }

        @Override
        public boolean canAccessSchema(String catalog, String schema) {
            requireLive();
            return catalog != null && schema != null && observation.canAccessSchema(catalog, schema);
        }

        @Override
        public boolean canShowSchemas(String catalog) {
            requireLive();
            return catalog != null && observation.canShowSchemas(catalog);
        }

        @Override
        public boolean canShowTables(String catalog, String schema) {
            requireLive();
            return catalog != null && schema != null && observation.canShowTables(catalog, schema);
        }

        @Override
        public boolean canShowColumns(String catalog, String schema, String table) {
            requireLive();
            return catalog != null && schema != null && table != null
                    && observation.canShowColumns(catalog, schema, table);
        }

        @Override
        public boolean canSelectTable(String catalog, String schema, String table) {
            requireLive();
            return catalog != null && schema != null && table != null
                    && observation.canSelectTable(catalog, schema, table);
        }
    }
}
