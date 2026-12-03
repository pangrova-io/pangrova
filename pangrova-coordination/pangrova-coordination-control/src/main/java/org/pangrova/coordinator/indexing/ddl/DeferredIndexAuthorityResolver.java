package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.generation.api.job.GenerationSubmissionAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.storage.NativeIndexArtifactLayout;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Resolves a replacement's real persisted subject under current role, tenant and permission authority. */
final class DeferredIndexAuthorityResolver {
    private DeferredIndexAuthorityResolver() {}

    static Resolved resolve(GenerationJobStore store, IndexMetadataStore indexes,
                            IndexDescriptor previous, IndexDescriptor replacement) {
        if (!previous.indexId().equals(replacement.indexId())
                || !previous.tenantId().equals(replacement.tenantId())
                || replacement.generation() != Math.addExact(previous.generation(), 1)) {
            throw new AccessDeniedException("Replacement index scope differs from its predecessor");
        }
        var resolved = resolveExisting(store, indexes, previous);
        var table = new QualifiedTableName(
                replacement.catalogName(), replacement.schemaName(), replacement.tableName());
        var expected = DeferredAuthorizationScope.raw(table, Set.copyOf(replacement.columnNames()), table);
        var previousScope = DeferredAuthorizationScope.raw(resolved.table(), Set.copyOf(previous.columnNames()),
                resolved.table());
        if (!previousScope.equals(expected)) {
            throw new AccessDeniedException("Replacement cannot expand the original index authorization scope");
        }
        return resolved;
    }

    static Resolved resolveExisting(GenerationJobStore store, IndexMetadataStore indexes, IndexDescriptor descriptor) {
        String tenant = descriptor.tenantId();
        var table = new QualifiedTableName(descriptor.catalogName(), descriptor.schemaName(), descriptor.tableName());
        var expected = DeferredAuthorizationScope.raw(table, Set.copyOf(descriptor.columnNames()), table);
        var published = store.findPublishedGeneration(tenant, descriptor.indexId(),
                Integer.toString(descriptor.generation()), descriptor.buildSnapshotId());
        if (published.isPresent()) {
            return authorizedDispatch(store, tenant, published.orElseThrow().jobId(), table, expected);
        }

        // No published generation exists. The exact captured attempt can still
        // retain its original subject after a failure before job publication.
        var attempt = indexes.findIndexGenerationSubmissionAttempt(
                descriptor.indexId(), descriptor.generation(), descriptor.buildSnapshotId());
        if (attempt.isPresent()) {
            String prepared = attempt.orElseThrow();
            String jobId = NativeIndexArtifactLayout.attempt(tenant, descriptor, prepared).jobId();
            if (store.findJob(tenant, jobId).isPresent()) {
                return authorizedDispatch(store, tenant, jobId, table, expected);
            }
            var pinOwner = new SnapshotPinOwner(descriptor.indexId(), descriptor.generation(), prepared);
            var pin = store.loadAuthorizedSnapshotPin(tenant, pinOwner.id());
            if (pin.isPresent()) {
                var intent = pin.orElseThrow();
                if (!intent.indexId().equals(descriptor.indexId()) || intent.generation() != descriptor.generation()
                        || !intent.attemptId().equals(prepared) || !tenant.equals(intent.tenantId())
                        || !intent.sourceId().equals(String.join(".", table.catalog(), table.schema(), table.table()))
                        || !intent.sourceSnapshot().equals(descriptor.buildSnapshotId())
                        || !intent.authority().authorizationScope().equals(expected)) {
                    throw new AccessDeniedException("Index metadata differs from its exact snapshot submission");
                }
                if (intent.jobId() != null) {
                    if (!jobId.equals(intent.jobId())) {
                        throw new AccessDeniedException("Snapshot intent belongs to another Native submission");
                    }
                    return authorizedDispatch(store, tenant, jobId, table, expected);
                }
                // The ledger proves only the submitting identity. Its current pin state
                // does not authorize source I/O; the replacement must acquire its own pin.
                return new Resolved(tenant, table,
                        new DeferredIndexSession(intent.authority().principal(), tenant, table));
            }
        }
        // CREATE may have failed before even reserving a snapshot pin. Reauthorize
        // only the atomically persisted registration owner; never invent a service user.
        if (descriptor.state() == org.pangrova.indexing.api.enums.IndexState.DROPPED) {
            throw new AccessDeniedException("A dropped Native index has no source-build authority");
        }
        return new Resolved(tenant, table, new DeferredIndexSession(
                indexes.loadAuthorizedBuildPrincipal(descriptor), tenant, table));
    }

    private static Resolved authorizedDispatch(
            GenerationJobStore store, String tenant, String jobId, QualifiedTableName table,
            DeferredAuthorizationScope expected) {
        var authority = store.loadAuthorizedDispatchSpec(tenant, jobId);
        if (!tenant.equals(authority.tenantId()) || !authority.authorizationScope().equals(expected)) {
            throw new AccessDeniedException("Index metadata differs from its persisted exact authorization scope");
        }
        return new Resolved(tenant, table, new DeferredIndexSession(authority.principal(), tenant, table));
    }

    static Resolved resolveSubmission(GenerationSubmissionAuthority authority) {
        var table = authority.authorizationScope().permissions().stream()
                .filter(permission -> permission.privilege() == org.pangrova.security.api.enums.Privilege.SELECT)
                .map(permission -> permission.table())
                .findFirst().orElseThrow(() -> new AccessDeniedException(
                        "Snapshot maintenance has no exact persisted source scope"));
        return new Resolved(authority.tenantId(), table,
                new DeferredIndexSession(authority.principal(), authority.tenantId(), table));
    }

    static Resolved resolveScalar(IndexDescriptor descriptor, String principal) {
        var table = new QualifiedTableName(
                descriptor.catalogName(), descriptor.schemaName(), descriptor.tableName());
        return new Resolved(descriptor.tenantId(), table,
                new DeferredIndexSession(principal, descriptor.tenantId(), table));
    }

    record Resolved(String tenantId, QualifiedTableName table, ConnectorSession session) {}

    private record DeferredIndexSession(String principal, String tenantId, QualifiedTableName table)
            implements ConnectorSession {
        @Override
        public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return java.util.Optional.empty();
        }

        @Override
        public String getUser() { return principal; }

        @Override
        public Optional<String> getCatalog() { return Optional.of(table.catalog()); }

        @Override
        public Optional<String> getSchema() { return Optional.of(table.schema()); }

        @Override
        public Map<String, String> getProperties() {
            return Map.of("user", principal, "tenant_id", tenantId,
                    "catalog", table.catalog(), "schema", table.schema());
        }
    }
}
