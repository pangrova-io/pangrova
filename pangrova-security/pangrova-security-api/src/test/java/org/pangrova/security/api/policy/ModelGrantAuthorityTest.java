package org.pangrova.security.api.policy;

import org.junit.jupiter.api.Test;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.enums.PrivilegeObjectType;
import org.pangrova.security.api.enums.PrivilegeOperation;
import org.pangrova.security.api.enums.RevokeBehavior;
import org.pangrova.security.api.grant.PrivilegeMutation;
import org.pangrova.security.api.grant.PrivilegeScope;

import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Model grants are an account-scoped authority that cannot widen table or file-space reach. */
class ModelGrantAuthorityTest {
    @Test
    void modelGrantCoversOnlyModelsAndNeverTablesOrColumns() {
        var exact = grant(Privilege.USAGE_MODEL, "MODEL", "ranker", null, null, null);
        var wildcard = grant(Privilege.USAGE_MODEL, "MODEL", "*", null, null, null);
        assertThat(exact.coversModel("ranker")).isTrue();
        assertThat(exact.coversModel("embed")).isFalse();
        assertThat(wildcard.coversModel("any.model")).isTrue();
        assertThat(exact.coversTable("catalog", "schema", "ranker")).isFalse();
        assertThat(exact.coversColumn("catalog", "schema", "ranker", "column")).isFalse();
        assertThat(grant(Privilege.USAGE_MODEL, "TABLE", "*", "*", "*", null).coversModel("ranker")).isFalse();
    }

    @Test
    void onlyModelPrivilegesBindOneModelScope() {
        var scope = new PrivilegeScope(PrivilegeObjectType.MODEL, "catalog.embed", null, null);
        assertThat(mutation(Privilege.USAGE_MODEL, scope).privileges()).containsExactly(Privilege.USAGE_MODEL);
        assertThatThrownBy(() -> mutation(Privilege.SELECT, scope))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> mutation(Privilege.USAGE_STAGE, scope))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void modelScopeRejectsNamespaceCoordinates() {
        assertThatThrownBy(() -> new PrivilegeScope(PrivilegeObjectType.MODEL, "ranker", "schema", null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static PrivilegeGrant grant(Privilege privilege, String objectType, String catalog,
            String schema, String table, String column) {
        return PrivilegeGrant.of("analyst", privilege, objectType, catalog, schema, table, column);
    }

    private static PrivilegeMutation mutation(Privilege privilege, PrivilegeScope scope) {
        return new PrivilegeMutation(UUID.randomUUID(), PrivilegeOperation.GRANT, Set.of(privilege),
                scope, Set.of("analyst"), false, RevokeBehavior.RESTRICT);
    }
}
