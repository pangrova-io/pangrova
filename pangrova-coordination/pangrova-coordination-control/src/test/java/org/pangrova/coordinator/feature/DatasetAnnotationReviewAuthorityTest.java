package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetAnnotationReviewAuthorityTest {
    private final List<String> checks = new ArrayList<>();
    private final QualifiedTableName source = new QualifiedTableName("lake", "raw", "cameras");

    @Test
    void metadataChecksAreForTheActualReviewerAndDoNotSubstituteThePublisher() {
        var policy = policy();
        var publisher = new UserIdentity("original-owner", Set.of(), Map.of(), Instant.EPOCH);
        var reviewer = new UserIdentity("independent-reviewer", Set.of(), Map.of(), Instant.EPOCH);
        TrainingDatasetStatementService.authorizeReviewMetadata(policy, publisher, source);
        TrainingDatasetStatementService.authorizeReviewMetadata(policy, reviewer, source);
        assertThat(checks).containsExactly("SELECT:original-owner", "METADATA:original-owner",
                "SELECT:independent-reviewer", "METADATA:independent-reviewer");
        var masked = new UserIdentity("restricted-reviewer", Set.of(), Map.of(), Instant.EPOCH);
        assertThatThrownBy(() -> TrainingDatasetStatementService.authorizeReviewMetadata(policy, masked, source))
                .isInstanceOf(AuthorizationDeniedException.class).hasMessageContaining("filtered");
        assertThat(checks).endsWith("SELECT:restricted-reviewer", "METADATA:restricted-reviewer");
    }

    private AccessControl policy() {
        return (AccessControl) Proxy.newProxyInstance(AccessControl.class.getClassLoader(),
                new Class<?>[] {AccessControl.class}, (proxy, method, args) -> {
                    if (method.isDefault() && method.getName().equals("beginReadAuthorization")) {
                        return InvocationHandler.invokeDefault(proxy, method, args);
                    }
                    assertThat(args).containsExactly(args[0], "lake", "raw", "cameras");
                    var actor = ((UserIdentity) args[0]).principal();
                    switch (method.getName()) {
                        case "checkCanSelectFromTable" -> checks.add("SELECT:" + actor);
                        case "checkCanReadTableMetadata" -> {
                            checks.add("METADATA:" + actor);
                            if (actor.equals("restricted-reviewer")) {
                                throw new AuthorizationDeniedException("Metadata is filtered for this reviewer");
                            }
                        }
                        default -> throw new AssertionError("Unexpected authority operation: " + method.getName());
                    }
                    return null;
                });
    }
}
