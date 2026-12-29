package org.pangrova.coordinator.ai.embedding;

import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.authorization.SynchronousGeneratedWrite;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Approves the exact protected write and its model versions in one authoritative view. */
@FunctionalInterface
public interface GeneratedWriteAuthorization {

    /** Authorize intent.scope(versions) before returning the same versions. Denial must throw. */
    List<ModelSnapshot> approve(Intent intent);

    /** Only compiled observations are carried across this boundary, never credentials or source rows. */
    record Intent(String principal, String tenant, boolean internalMaterialization,
            WriteDeclarationSnapshot declaration, List<TablePermission> permissions,
            Set<String> models, Optional<SynchronousGeneratedWrite> synchronous) {
        public Intent {
            if (principal.isBlank() || tenant.isBlank() || declaration.hasGeneratedColumns() == models.isEmpty()) {
                throw new AuthorizationDeniedException("Incomplete generated write intent");
            }
            permissions = List.copyOf(permissions);
            models = Set.copyOf(models);
            Objects.requireNonNull(synchronous, "synchronous");
        }

        /** Reject even a well-formed contract set if it belongs to different model names. */
        public DeferredAuthorizationScope scope(List<ModelSnapshot> versions) {
            if (versions.size() != models.size()
                    || !models.equals(versions.stream().map(ModelSnapshot::logicalName).collect(Collectors.toSet()))) {
                throw new AuthorizationDeniedException("Write authority returned a different model set");
            }
            return new DeferredAuthorizationScope(permissions, Optional.of(
                    new DeferredAuthorizationScope.DefinitionSnapshot(declaration, versions, synchronous)));
        }
    }
}
