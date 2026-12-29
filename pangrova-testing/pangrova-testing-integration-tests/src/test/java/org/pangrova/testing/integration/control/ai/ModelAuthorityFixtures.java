package org.pangrova.testing.integration.control.ai;

import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;

import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.metadata.testinfra.GenerationStoreFixture;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;

/** Composes real model and artifact authorities for cross-domain consumer tests. */
public final class ModelAuthorityFixtures {
    private static final CurrentModelAuthority MODELS =
            new JdbcCurrentModelAuthority();
    private static final GenerationStoreFixture ARTIFACTS = new GenerationStoreFixture(MODELS, TableWriteAuthorityFixture.create());

    private ModelAuthorityFixtures() {}

    public static CurrentModelAuthority models() {
        return MODELS;
    }

    public static GenerationStoreFixture artifacts() {
        return ARTIFACTS;
    }
}
