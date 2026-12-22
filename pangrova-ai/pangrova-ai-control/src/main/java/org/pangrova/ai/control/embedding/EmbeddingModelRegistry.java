package org.pangrova.ai.control.embedding;

import org.pangrova.ai.control.exception.EmbeddingRegistryAccessDeniedException;
import org.pangrova.ai.control.exception.ModelAlreadyExistsException;
import org.pangrova.ai.control.exception.ModelDropUnavailableException;
import org.pangrova.ai.control.exception.ModelNotFoundException;
import org.pangrova.ai.control.exception.VersionConflictException;

import org.pangrova.ai.api.embedding.EmbeddingModelDescriptor;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.List;
import java.util.Optional;

/**
 * Catalog-level registry for embedding model configurations.
 *
 * <p>Manages the lifecycle of registered embedding models (CREATE, ALTER, DROP, SHOW)
 * with version tracking and RBAC enforcement. Model configurations are stored as
 * {@link EmbeddingModelDescriptor} instances; actual credentials are never persisted
 * (only opaque secret references).</p>
 *
 * <p>Thread safety: implementations must be safe for concurrent use.</p>
 *
 * <p>Authority is exactly the {@code MODEL} privilege grant set in force for the caller:
 * {@code MANAGE_MODEL} on the model name to create, alter, or drop an entry, and {@code USAGE_MODEL}
 * to read or invoke it. No role name or identity group implicitly grants either. Every method decides
 * authorization before reporting whether a name is registered, so an unprivileged caller learns
 * neither the existence nor the absence of a model.</p>
 *
 * <p>Every accessor takes the caller's identity: this registry exposes no unauthenticated read. The
 * {@code VECTOR(d)} dimension contract is deliberately not checked here — it is enforced against the
 * exact Worker deployment output type at write admission
 * ({@code DurableGeneratedValueBuildService.requireModelDimension}) and on the provider response
 * ({@code EmbeddingResultValidator}), which are the two places that hold the authoritative fence.</p>
 */
public interface EmbeddingModelRegistry {

    /**
     * Authorizes CREATE before the Coordinator resolves any Worker deployment metadata.
     *
     * @param name model name requested by SQL
     * @param user authenticated user performing the operation
     * @throws EmbeddingRegistryAccessDeniedException if user lacks {@code MANAGE_MODEL} on the name
     */
    void authorizeCreate(String name, UserIdentity user);

    /**
     * Authorizes ALTER and captures the exact catalog incarnation before any
     * Worker deployment metadata is resolved.
     */
    EmbeddingModelAlterTarget prepareAlter(String name, UserIdentity user);

    /**
     * Registers a new embedding model configuration.
     *
     * @param descriptor the model configuration (version must be 0 for new models)
     * @param user       the authenticated user performing the operation
     * @throws ModelAlreadyExistsException if a model with the same name already exists
     * @throws EmbeddingRegistryAccessDeniedException if user lacks {@code MANAGE_MODEL} on the name
     */
    void create(EmbeddingModelDescriptor descriptor, UserIdentity user);

    /**
     * Updates an existing model configuration with optimistic concurrency.
     * Increments the version atomically. In-flight requests complete with the
     * version at request start; new requests use the updated configuration.
     *
     * @param target          exact name/version/incarnation captured by {@link #prepareAlter}
     * @param replacement     complete next revision, already bound to an exact Worker deployment
     * @param user            the authenticated user performing the operation
     * @return the updated descriptor with incremented version
     * @throws ModelNotFoundException if no model with the given name exists
     * @throws VersionConflictException if the current version does not match expectedVersion
     * @throws EmbeddingRegistryAccessDeniedException if user lacks {@code MANAGE_MODEL} on the name
     */
    EmbeddingModelDescriptor alter(
            EmbeddingModelAlterTarget target,
            EmbeddingModelDescriptor replacement,
            UserIdentity user);

    /**
     * Requests model removal. Currently rejects both modes without mutation until
     * generated-column definitions have a durable dependency authority.
     *
     * @param name    the model name to drop
     * @param cascade requested dependency behavior; currently both values fail closed because
     *                connector table definitions and the registry lack one atomic authority
     * @param user    the authenticated user performing the operation
     * @throws ModelNotFoundException if no model with the given name exists
     * @throws ModelDropUnavailableException until durable dependency coordination is available
     * @throws EmbeddingRegistryAccessDeniedException if user lacks {@code MANAGE_MODEL} on the name
     */
    void drop(String name, boolean cascade, UserIdentity user);

    /**
     * Retrieves a model descriptor by name, deciding authorization first so the call cannot be
     * used to probe which model names are registered.
     *
     * @param name the model name
     * @param user the authenticated user performing the operation
     * @return the descriptor if found
     * @throws EmbeddingRegistryAccessDeniedException if user lacks {@code USAGE_MODEL} on the name,
     *         whether or not that name is registered
     */
    Optional<EmbeddingModelDescriptor> find(String name, UserIdentity user);

    /**
     * Lists all registered embedding models visible to the user.
     *
     * @param user the authenticated user performing the operation
     * @return list of model descriptors the user has USAGE_MODEL grant on
     */
    List<EmbeddingModelDescriptor> listAll(UserIdentity user);
}
