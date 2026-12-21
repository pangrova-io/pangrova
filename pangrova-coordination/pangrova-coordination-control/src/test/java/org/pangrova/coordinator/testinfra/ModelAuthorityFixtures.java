package org.pangrova.coordinator.testinfra;

import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;

import org.pangrova.ai.control.embedding.ConcurrentMapEmbeddingModelRegistry;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.workflow.postgresql.generation.PostgresGenerationStores;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;

import java.util.List;
import java.util.Set;

/** Composes real model and artifact authorities for cross-domain consumer tests. */
public final class ModelAuthorityFixtures {
    private static final CurrentModelAuthority MODELS =
            new JdbcCurrentModelAuthority();
    private static final PostgresGenerationStores ARTIFACTS = new PostgresGenerationStores(MODELS, TableWriteAuthorityFixture.create());

    private ModelAuthorityFixtures() {}

    public static CurrentModelAuthority models() {
        return MODELS;
    }

    public static PostgresGenerationStores artifacts() {
        return ARTIFACTS;
    }

    /**
     * Builds an in-memory registry whose authority is an explicit {@code MANAGE_MODEL} plus
     * {@code USAGE_MODEL} grant on every model, held only by the listed principals. This is the
     * same grant shape {@code security_grants} stores, so a test cannot pass by relying on
     * identity-group membership that SQL authorization would never honour.
     */
    public static ConcurrentMapEmbeddingModelRegistry modelGrantRegistry(String... privilegedPrincipals) {
        return modelGrantRegistry(List.of(Privilege.MANAGE_MODEL, Privilege.USAGE_MODEL),
                privilegedPrincipals);
    }

    /** Same fixture with an explicit privilege set, for tests that need one gate without the other. */
    public static ConcurrentMapEmbeddingModelRegistry modelGrantRegistry(
            List<Privilege> privileges, String... privilegedPrincipals) {
        Set<String> privileged = Set.of(privilegedPrincipals);
        return new ConcurrentMapEmbeddingModelRegistry(user -> privileged.contains(user.principal())
                ? privileges.stream()
                        .map(privilege -> PrivilegeGrant.of("model_grant_fixture",
                                privilege, "MODEL", "*", null, null, null))
                        .toList()
                : List.of());
    }
}
