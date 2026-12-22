package org.pangrova.ai.control.embedding;

import org.pangrova.ai.control.exception.EmbeddingRegistryAccessDeniedException;
import org.pangrova.ai.control.exception.ModelAlreadyExistsException;
import org.pangrova.ai.control.exception.ModelDropUnavailableException;
import org.pangrova.ai.control.exception.ModelNotFoundException;
import org.pangrova.ai.control.exception.VersionConflictException;

import org.pangrova.ai.api.embedding.EmbeddingModelDescriptor;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.PrivilegeGrants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.pangrova.common.concurrency.ThreadSafe;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;

/**
 * Thread-safe in-memory implementation of the embedding model registry.
 * Uses ConcurrentHashMap for lock-free reads and atomic compute operations
 * for version-tracked writes.
 *
 * <p>Authorization is the {@code MODEL} privilege set supplied for the caller by the injected
 * grant source, exactly as the durable registry decides: {@code MANAGE_MODEL} to register and alter
 * a definition, {@code USAGE_MODEL} to invoke or list it. Group membership never authorizes
 * anything on its own, so this implementation cannot drift from the PostgreSQL one.</p>
 */
@ThreadSafe
public final class ConcurrentMapEmbeddingModelRegistry implements EmbeddingModelRegistry {

    private static final Logger LOG = LoggerFactory.getLogger(ConcurrentMapEmbeddingModelRegistry.class);

    private final ConcurrentMap<String, RegisteredModel> models = new ConcurrentHashMap<>();
    private final Set<String> dependentModels = ConcurrentHashMap.newKeySet();
    private final Function<UserIdentity, List<PrivilegeGrant>> currentGrants;

    /**
     * Creates an in-memory registry that reads the caller's current model privileges from the
     * supplied source, which is consulted per operation so a revoked grant takes effect immediately.
     */
    public ConcurrentMapEmbeddingModelRegistry(Function<UserIdentity, List<PrivilegeGrant>> currentGrants) {
        this.currentGrants = Objects.requireNonNull(currentGrants, "currentGrants required");
    }

    @Override
    public void authorizeCreate(String name, UserIdentity user) {
        requireAdmin(user, "CREATE", name);
    }

    @Override
    public EmbeddingModelAlterTarget prepareAlter(String name, UserIdentity user) {
        requireAdmin(user, "ALTER", name);
        RegisteredModel model = models.get(name);
        if (model == null) {
            throw new ModelNotFoundException(name);
        }
        return model.alterTarget();
    }

    @Override
    public void create(EmbeddingModelDescriptor descriptor, UserIdentity user) {
        authorizeCreate(descriptor.name(), user);
        if (descriptor.version() != 0) {
            throw new IllegalArgumentException("New model version must be 0, got: " + descriptor.version());
        }

        RegisteredModel existing = models.putIfAbsent(
                descriptor.name(), RegisteredModel.create(descriptor));
        if (existing != null) {
            throw new ModelAlreadyExistsException(descriptor.name());
        }
        LOG.info("Embedding model created: name={}, provider={}, dimension={}, user={}",
                descriptor.name(), descriptor.provider(), descriptor.dimension(), user.principal());
    }

    @Override
    public EmbeddingModelDescriptor alter(
            EmbeddingModelAlterTarget target,
            EmbeddingModelDescriptor replacement, UserIdentity user) {
        String name = target.descriptor().name();
        requireAdmin(user, "ALTER", name);

        RegisteredModel current = models.get(name);
        if (current == null) {
            throw new ModelNotFoundException(name);
        }
        EmbeddingModelRevision.requireValidReplacement(
                name, current.descriptor(), replacement, target.descriptor().version());
        if (!current.incarnationId().equals(target.incarnationId())) {
            throw new VersionConflictException(
                    name, target.descriptor().version(), current.descriptor().version());
        }
        RegisteredModel updated = new RegisteredModel(replacement, current.incarnationId());
        boolean replaced = models.replace(name, current, updated);
        if (!replaced) {
            RegisteredModel actual = models.get(name);
            int actualVersion = actual != null ? actual.descriptor().version() : -1;
            throw new VersionConflictException(
                    name, target.descriptor().version(), actualVersion);
        }

        LOG.info("Embedding model altered: name={}, version={}->{}, user={}",
                name, target.descriptor().version(), replacement.version(), user.principal());
        return replacement;
    }

    @Override
    public void drop(String name, boolean cascade, UserIdentity user) {
        requireAdmin(user, "DROP", name);

        RegisteredModel existing = models.get(name);
        if (existing == null) {
            throw new ModelNotFoundException(name);
        }

        throw new ModelDropUnavailableException(name);
    }

    @Override
    public Optional<EmbeddingModelDescriptor> find(String name, UserIdentity user) {
        requireUsage(user, "FIND", name);
        return Optional.ofNullable(models.get(name)).map(RegisteredModel::descriptor);
    }

    @Override
    public List<EmbeddingModelDescriptor> listAll(UserIdentity user) {
        // Visibility is per model: a grant naming one model must not reveal the others.
        var grants = currentGrants.apply(user);
        return models.values().stream()
                .filter(model -> PrivilegeGrants.coversModel(grants, model.descriptor().name(),
                        Privilege.USAGE_MODEL))
                .map(RegisteredModel::descriptor)
                .toList();
    }

    /**
     * Registers a model name as having dependent auto-embedding columns.
     * Used by DDL executors when creating GENERATED ALWAYS AS columns.
     */
    public void registerDependency(String modelName) {
        dependentModels.add(modelName);
    }

    /**
     * Removes a model dependency registration.
     * Used when the last dependent column referencing this model is dropped.
     */
    public void removeDependency(String modelName) {
        dependentModels.remove(modelName);
    }

    private record RegisteredModel(
            EmbeddingModelDescriptor descriptor,
            String incarnationId) {

        private static RegisteredModel create(EmbeddingModelDescriptor descriptor) {
            return new RegisteredModel(descriptor, java.util.UUID.randomUUID().toString());
        }

        private EmbeddingModelAlterTarget alterTarget() {
            return new EmbeddingModelAlterTarget(descriptor, incarnationId);
        }
    }

    private void requireAdmin(UserIdentity user, String operation, String modelName) {
        require(user, operation, modelName, Privilege.MANAGE_MODEL);
    }

    private void requireUsage(UserIdentity user, String operation, String modelName) {
        require(user, operation, modelName, Privilege.USAGE_MODEL);
    }

    private void require(UserIdentity user, String operation, String modelName, Privilege required) {
        if (!PrivilegeGrants.coversModel(currentGrants.apply(user), modelName, required)) {
            throw new EmbeddingRegistryAccessDeniedException(user.principal(), operation, modelName);
        }
    }
}
