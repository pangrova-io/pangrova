package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.metastore.client.FileRegistryAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.StageImportAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogAclView;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.VerifiedCatalogAcl;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import java.util.UUID;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Authoritative Meta FILE/Stage tenant resolution and ACL evaluation. Every
 * subject view comes from one fresh typed SourceAuthority ACL observation on
 * the selected mTLS channel; no PostgreSQL tenant, role or grant lookup is a
 * fallback in Meta mode.
 *
 * <p>One {@link #read(Supplier)} boundary pins the same verified ACL
 * observation for every check through publication, including nested calls.
 * Expiration fails the entire issuance. An independent call always reads a
 * fresh current observation.</p>
 */
final class CoordinatorMetaFileAuthority implements FileSpaceAuthority {
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_CALL_TIMEOUT = Duration.ofSeconds(10);

    private final CoordinatorMetaRuntime runtime;
    private final ThreadLocal<Scope> activeScope = new ThreadLocal<>();

    CoordinatorMetaFileAuthority(CoordinatorMetaRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
    }

    @Override
    public <T> T read(Supplier<T> operation) {
        Objects.requireNonNull(operation, "operation");
        Scope previous = activeScope.get();
        if (previous != null) {
            return issue(previous, operation);
        }
        Scope current = new Scope();
        // Only a new issuance may join a selected renewal. Once entered,
        // the scope stays fenced by every subsequent readiness observation.
        try {
            runtime.requireConfirmedReady(current.workflow);
        } catch (IllegalStateException | StatusRuntimeException unavailable) {
            throw new FileStorageException("Meta file authority is no longer live", unavailable);
        }
        activeScope.set(current);
        try {
            return issue(current, operation);
        } finally {
            activeScope.remove();
        }
    }

    private <T> T issue(Scope scope, Supplier<T> operation) {
        requireLive(scope);
        T result = operation.get();
        // Storage-profile selection and signing may outlive the ACL or the
        // local Ready lease. Never publish a grant across either boundary.
        requireLive(scope);
        return result;
    }

    private void requireLive(Scope scope) {
        if (scope.failed) {
            throw new FileStorageException("Meta file authority is no longer live");
        }
        try {
            runtime.requireLive();
            if (scope.selected != null) {
                scope.selected.requireLive();
            }
        } catch (IllegalStateException | StatusRuntimeException unavailable) {
            // An observed loss of readiness invalidates this issuance even
            // when a renewal completes before its outer operation returns.
            scope.failed = true;
            throw new FileStorageException("Meta file authority is no longer live", unavailable);
        }
    }

    @Override
    public UserIdentity resolve(UserIdentity authenticated, FileSpace space) {
        Objects.requireNonNull(space, "space");
        return evaluate(authenticated, observation -> {
            if ((!observation.allowedCatalogs().isEmpty()
                        && !observation.allowedCatalogs().contains(space.catalog()))
                    || (!observation.allowedSchemas().isEmpty()
                        && !observation.allowedSchemas().contains(space.schema()))) {
                throw new AccessDeniedException("File space is outside the current tenant namespace");
            }
            Map<String, String> attributes = new HashMap<>(authenticated.attributes());
            attributes.put("tenant_id", observation.tenant());
            return new UserIdentity(authenticated.principal(), authenticated.groups(),
                    attributes, authenticated.authenticatedAt());
        });
    }

    /** Resolve the current Meta tenant before a Stage job lookup, including requests without a Stage ID. */
    String activeTenant(UserIdentity user) {
        return evaluate(user, SourceCatalogAclView.Observation::tenant);
    }

    private <T> T evaluate(UserIdentity user, Function<SourceCatalogAclView.Observation, T> decision) {
        if (user == null || user.principal() == null || user.principal().isBlank()) {
            throw new AccessDeniedException("Authenticated principal is required for file access");
        }
        // Standalone SQL checks have the same publication boundary as nested
        // Stage and ticket operations, without extending the original proof.
        return read(() -> decision.apply(observation(user.attributes().get("tenant_id"), user.principal())));
    }

    @Override
    public void requireCurrentSubject(UserIdentity selected, FileSpace space) {
        Scope scope = activeScope.get();
        if (scope == null || scope.selected == null) {
            throw new FileStorageException("File signing requires the original Meta ACL observation");
        }
        FileSpaceAuthority.super.requireCurrentSubject(selected, space);
        requireLive(scope);
    }

    /** Requires one exact FILE/Stage/storage-profile privilege for the authenticated subject. */
    void require(UserIdentity user, SourceCatalogAclView.FileCheck check) {
        Objects.requireNonNull(check, "check");
        if (!evaluate(user, observation -> observation.authorizedFile(check))) {
            throw new AuthorizationDeniedException(message(user, check));
        }
    }

    Optional<TableControlRecord> stageTable(UUID id) {
        var scope = activeScope.get();
        if (scope == null || scope.selected == null) throw new AccessDeniedException("Missing FILE subject");
        requireLive(scope);
        var user = scope.selected.observation();
        var result = runtime.fileRegistryAuthority().stageImports().locate(id, user.tenant(), user.principal(),
                user.authorizationRevision(), scope.deadline, scope.workflow);
        if (!(result instanceof FileRegistryAuthorityClient.Found<StageImportAuthorityClient.Located> found)) {
            scope.failed = true;
            if (result instanceof FileRegistryAuthorityClient.Rejected<StageImportAuthorityClient.Located> refused
                    && refused.reason() != SourceAuthorityUnavailable.Reason.PERMISSION_DENIED) {
                throw MetaFileRegistryCall.refused("resolve Stage table", refused.reason());
            }
            throw new AccessDeniedException("Stage destination is unavailable");
        }
        requireLive(scope);
        var cut = found.value();
        var target = cut.target();
        scope.target = target;
        // Read projection only. These timestamps describe the observation, never a writable registration.
        return Optional.of(TableControlRecord.builder().tableId(id)
                .name(target.catalog(), target.schema(), target.table()).format("lance")
                .formatTableUuid(target.physicalId()).formatLocation(target.datasetUri())
                .ownershipMode(OwnershipMode.MANAGED).state(TableControlState.ACTIVE)
                .provenance(TableControlProvenance.CREATED).observationTenant(target.tenant())
                .catalogIncarnationId(target.catalogIncarnation()).catalogRevision(target.catalogRevision())
                .metadataRevision(cut.revision()).createdAt(cut.observed()).updatedAt(cut.observed()).build());
    }

    ConnectorTableMetadata stageDeclaration(TableControlRecord table, UserIdentity actor,
            Optional<java.nio.file.Path> plugins) {
        var scope = activeScope.get();
        if (scope == null || scope.target == null || !scope.target.tableId().equals(table.tableId())
                || !scope.target.principal().equals(actor.principal())
                || !scope.target.tenant().equals(actor.attributes().get("tenant_id"))) {
            throw new AccessDeniedException("Stage table changed during authorization");
        }
        requireLive(scope);
        var declaration = new MetaStageTableDeclaration(runtime, plugins).read(scope.target);
        requireLive(scope);
        return declaration;
    }

    /** Capture the current managed Lance head only inside the original FILE subject boundary. */
    long currentStageBase(TableControlRecord target, String tenant) {
        var scope = activeScope.get();
        if (scope == null || scope.selected == null || !scope.selected.observation().tenant().equals(tenant)
                || !target.isUsable() || !"lance".equalsIgnoreCase(target.format()) || target.formatTableUuid() == null
                || target.catalogIncarnationId() == null || target.catalogRevision() == null
                || target.formatLocation() == null) {
            throw new AccessDeniedException("Stage base requires the current FILE subject and exact Lance table");
        }
        requireLive(scope);
        var subject = scope.selected.observation();
        var destination = new StageImportAuthorityClient.Destination(tenant, subject.principal(),
                subject.authorizationRevision(), target.catalog(), target.catalogIncarnationId(),
                target.catalogRevision(), target.schema(), target.table(), target.tableId(), target.formatTableUuid(),
                target.formatLocation());
        try {
            var result = runtime.fileRegistryAuthority().stageImports().currentBase(
                    destination, scope.deadline, scope.workflow);
            if (result instanceof FileRegistryAuthorityClient.Found<Long> found) {
                requireLive(scope);
                return found.value();
            }
            scope.failed = true;
            if (result instanceof FileRegistryAuthorityClient.Rejected<Long> refused
                    && refused.reason() != SourceAuthorityUnavailable.Reason.PERMISSION_DENIED) {
                throw MetaFileRegistryCall.refused("read Stage base", refused.reason());
            }
            throw new AccessDeniedException("Stage destination is no longer authorized");
        } catch (StatusRuntimeException | IllegalStateException failure) {
            scope.failed = true;
            throw new FileStorageException("Stage destination head could not be confirmed", failure);
        }
    }

    private SourceCatalogAclView.Observation observation(String claimedTenant, String principal) {
        Scope scope = activeScope.get();
        if (scope.selected == null) {
            try {
                scope.selected = load(scope, claimedTenant, principal);
            } catch (FileStorageException | AccessDeniedException failure) {
                scope.failed = true;
                throw failure;
            }
            scope.resolvedWithoutClaim = claimedTenant == null;
            requireLive(scope);
        }
        var observation = scope.selected.observation();
        // An initially absent claim is resolved uniquely by Meta. An
        // explicit claim alone did not establish unique membership.
        if (!principal.equals(observation.principal())
                || (claimedTenant == null ? !scope.resolvedWithoutClaim
                        : !claimedTenant.equals(observation.tenant()))) {
            throw new AccessDeniedException("File subject changed during authorization");
        }
        return observation;
    }

    private VerifiedCatalogAcl load(Scope scope, String claimedTenant, String principal) {
        SourceCatalogAuthorityClient client = client();
        try {
            var result = client.readFileAcl(Optional.ofNullable(claimedTenant), principal,
                    Optional.empty(), OptionalLong.empty(), scope.deadline, scope.workflow);
            if (result instanceof VerifiedCatalogAcl verified) {
                return verified;
            }
            var unavailable = (SourceCatalogAuthorityClient.Unavailable) result;
            if (unavailable.reason() == SourceAuthorityUnavailable.Reason.PERMISSION_DENIED) {
                throw new AccessDeniedException("File subject has no current active tenant membership");
            }
            throw new FileStorageException("Meta file authority is unavailable: " + unavailable.reason());
        } catch (StatusRuntimeException rpc) {
            io.grpc.Status.Code code = rpc.getStatus().getCode();
            if (code == io.grpc.Status.Code.PERMISSION_DENIED
                    || code == io.grpc.Status.Code.UNAUTHENTICATED) {
                throw new AccessDeniedException("Meta file authority denied this identity");
            }
            throw new FileStorageException("Meta file authority is unavailable", rpc);
        } catch (IllegalStateException failure) {
            throw new FileStorageException("Meta file authority is unavailable", failure);
        }
    }

    private SourceCatalogAuthorityClient client() {
        try {
            return runtime.sourceCatalogAuthority();
        } catch (RuntimeException unavailable) {
            throw new FileStorageException("Meta file authority is unavailable", unavailable);
        }
    }

    private static String message(UserIdentity user, SourceCatalogAclView.FileCheck check) {
        if (check.object() == SourceCatalogAclView.FileObject.STORAGE_PROFILE) {
            return "User '%s' lacks %s on storage profile '%s'".formatted(
                    user.principal(), check.privilege(), check.name());
        }
        String kind = check.object().name().toLowerCase(java.util.Locale.ROOT);
        return "User '%s' lacks %s on %s %s.%s.%s".formatted(
                user.principal(), check.privilege(), kind, check.catalog(), check.schema(),
                check.name() == null ? "*" : check.name());
    }

    private static final class Scope {
        private final Instant deadline = MetaCallDeadline.absoluteAfter(CALL_TIMEOUT);
        private final MetaCallDeadline workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        private VerifiedCatalogAcl selected;
        private StageImportAuthorityClient.Destination target;
        private boolean resolvedWithoutClaim;
        private boolean failed;
    }
}
