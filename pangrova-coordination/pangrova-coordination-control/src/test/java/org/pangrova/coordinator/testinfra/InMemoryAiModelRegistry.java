package org.pangrova.coordinator.testinfra;

import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.ai.control.exception.EmbeddingRegistryAccessDeniedException;
import org.pangrova.ai.control.exception.ModelAlreadyExistsException;
import org.pangrova.ai.control.exception.ModelNotFoundException;
import org.pangrova.ai.control.exception.VersionConflictException;
import org.pangrova.ai.control.model.AiModelAlterTarget;
import org.pangrova.ai.control.model.AiModelRegistry;
import org.pangrova.ai.control.model.AiModelRevision;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.PrivilegeGrants;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;

/** In-memory native AI model catalog for coordinator tests; authority is an exact MODEL grant. */
public final class InMemoryAiModelRegistry implements AiModelRegistry {

    private final ConcurrentMap<String, RegisteredModel> models = new ConcurrentHashMap<>();
    private final Function<UserIdentity, List<PrivilegeGrant>> currentGrants;

    public InMemoryAiModelRegistry(Function<UserIdentity, List<PrivilegeGrant>> currentGrants) {
        this.currentGrants = java.util.Objects.requireNonNull(currentGrants, "currentGrants");
    }

    public static InMemoryAiModelRegistry modelGrantRegistry(String... privilegedPrincipals) {
        var privileged = java.util.Set.of(privilegedPrincipals);
        return new InMemoryAiModelRegistry(user -> privileged.contains(user.principal())
                ? List.of(PrivilegeGrant.of("model_grant_fixture", Privilege.MANAGE_MODEL,
                                "MODEL", "*", null, null, null),
                        PrivilegeGrant.of("model_grant_fixture", Privilege.USAGE_MODEL,
                                "MODEL", "*", null, null, null))
                : List.of());
    }

    @Override
    public void authorizeCreate(String name, UserIdentity user) {
        require(user, "CREATE", name, Privilege.MANAGE_MODEL);
    }

    @Override
    public AiModelAlterTarget prepareAlter(String name, UserIdentity user) {
        require(user, "ALTER", name, Privilege.MANAGE_MODEL);
        RegisteredModel current = models.get(name);
        if (current == null) throw new ModelNotFoundException(name);
        return new AiModelAlterTarget(current.descriptor(), current.incarnationId());
    }

    @Override
    public void create(AiModelCatalogDescriptor descriptor, UserIdentity user) {
        require(user, "CREATE", descriptor.name(), Privilege.MANAGE_MODEL);
        if (descriptor.version() != 0) {
            throw new IllegalArgumentException("New model version must be 0");
        }
        RegisteredModel existing = models.putIfAbsent(descriptor.name(),
                new RegisteredModel(descriptor, UUID.randomUUID().toString()));
        if (existing != null) throw new ModelAlreadyExistsException(descriptor.name());
    }

    @Override
    public AiModelCatalogDescriptor alter(
            AiModelAlterTarget target, AiModelCatalogDescriptor replacement, UserIdentity user) {
        String name = target.descriptor().name();
        require(user, "ALTER", name, Privilege.MANAGE_MODEL);
        RegisteredModel current = models.get(name);
        if (current == null) throw new ModelNotFoundException(name);
        AiModelRevision.requireValidReplacement(
                name, current.descriptor(), replacement, target.descriptor().version());
        if (!current.incarnationId().equals(target.incarnationId())) {
            throw new VersionConflictException(
                    name, target.descriptor().version(), current.descriptor().version());
        }
        RegisteredModel updated = new RegisteredModel(replacement, current.incarnationId());
        if (!models.replace(name, current, updated)) {
            throw new VersionConflictException(
                    name, target.descriptor().version(), current.descriptor().version());
        }
        return replacement;
    }

    @Override
    public Optional<AiModelCatalogDescriptor> find(String name, UserIdentity user) {
        require(user, "FIND", name, Privilege.USAGE_MODEL);
        return Optional.ofNullable(models.get(name)).map(RegisteredModel::descriptor);
    }

    @Override
    public List<AiModelCatalogDescriptor> listAll(UserIdentity user) {
        var grants = currentGrants.apply(user);
        return models.values().stream()
                .filter(model -> PrivilegeGrants.coversModel(
                        grants, model.descriptor().name(), Privilege.USAGE_MODEL))
                .map(RegisteredModel::descriptor)
                .toList();
    }

    /** Test-only inspection without granting a caller visibility. */
    public Map<String, AiModelCatalogDescriptor> snapshot() {
        return models.values().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                model -> model.descriptor().name(), RegisteredModel::descriptor));
    }

    private void require(UserIdentity user, String operation, String name, Privilege required) {
        if (!PrivilegeGrants.coversModel(currentGrants.apply(user), name, required)) {
            throw new EmbeddingRegistryAccessDeniedException(user.principal(), operation, name);
        }
    }

    private record RegisteredModel(AiModelCatalogDescriptor descriptor, String incarnationId) {}
}
