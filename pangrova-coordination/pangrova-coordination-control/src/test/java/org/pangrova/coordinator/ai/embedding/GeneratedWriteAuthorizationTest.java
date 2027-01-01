package org.pangrova.coordinator.ai.embedding;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedWriteAuthorizationTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "sales", "products");
    private static final WriteDeclarationSnapshot DECLARATION =
            new WriteDeclarationSnapshot(TABLE, "a".repeat(64), "b".repeat(64), true);

    @Test
    void bindsExactReadPolicyAndMatchingModelVersions() {
        var intent = intent();
        var version = model("embedding");
        var scope = intent.scope(List.of(version));

        assertThat(scope.permissions()).containsExactlyElementsOf(intent.permissions());
        assertThat(scope.permissions().get(0).observedPolicy().rowFilter()).contains("active");
        assertThat(scope.definitionSnapshot().orElseThrow().models()).containsExactly(version);
        assertThat(scope.definitionSnapshot().orElseThrow().declaration()).isEqualTo(DECLARATION);
    }

    @Test
    void rejectsSubstitutedMissingAndDuplicateModelVersions() {
        var intent = intent();
        assertThatThrownBy(() -> intent.scope(List.of(model("unrelated"))))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> intent.scope(List.of()))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> intent.scope(List.of(model("embedding"), model("embedding"))))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    private static GeneratedWriteAuthorization.Intent intent() {
        var read = new TablePermission(TABLE, Set.of("title"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.of("active"), Map.of("title", Optional.of("lower(title)"))));
        var write = new TablePermission(TABLE, Set.of(), Privilege.INSERT, AuthorizedReadMode.NONE,
                PolicySnapshot.empty());
        return new GeneratedWriteAuthorization.Intent("alice", "sales", false, DECLARATION, List.of(read, write),
                Set.of("embedding"), Optional.empty());
    }

    private static ModelSnapshot model(String name) {
        return new ModelSnapshot(name, "contract", 1, "release", "c".repeat(64));
    }
}
