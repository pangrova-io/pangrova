package org.pangrova.ai.control.model;

import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.List;
import java.util.Optional;

/**
 * Catalog-level registry for native AI_COMPLETE and MULTIMODAL model
 * configurations. Authority is the exact {@code MODEL} privilege grant set:
 * {@code MANAGE_MODEL} for create/alter and {@code USAGE_MODEL} for reads.
 */
public interface AiModelRegistry {

    /** Authorizes CREATE before any Worker deployment metadata is resolved. */
    void authorizeCreate(String name, UserIdentity user);

    /** Authorizes ALTER and captures the exact catalog incarnation. */
    AiModelAlterTarget prepareAlter(String name, UserIdentity user);

    /** Registers a new native AI model configuration at version zero. */
    void create(AiModelCatalogDescriptor descriptor, UserIdentity user);

    /** Updates an existing native AI model with optimistic concurrency. */
    AiModelCatalogDescriptor alter(
            AiModelAlterTarget target, AiModelCatalogDescriptor replacement, UserIdentity user);

    /** Retrieves one exact native AI model descriptor after deciding authorization. */
    Optional<AiModelCatalogDescriptor> find(String name, UserIdentity user);

    /** Lists all registered native AI models visible to the user. */
    List<AiModelCatalogDescriptor> listAll(UserIdentity user);
}
