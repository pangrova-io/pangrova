package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcOrdinaryWriteActionsTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "db", "target");

    @Test
    void matchedUpdatesNeedTheOriginalProtectedTargetReadAndUpdatePrivilege() {
        var matched = receipt(true, Privilege.UPDATE);
        JdbcCatalogWriteGuard.requireOrdinaryActions(matched, "UPDATE", false);
        JdbcCatalogWriteGuard.requireOrdinaryActions(matched, "MERGE", false);
        assertThatThrownBy(() -> JdbcCatalogWriteGuard.requireOrdinaryActions(matched, "INSERT", false))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> JdbcCatalogWriteGuard.requireOrdinaryActions(
                receipt(false, Privilege.UPDATE), "UPDATE", false)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> JdbcCatalogWriteGuard.requireOrdinaryActions(
                receipt(true, Privilege.INSERT), "MERGE", false)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> JdbcCatalogWriteGuard.requireOrdinaryActions(
                receipt(true, Privilege.DELETE, Privilege.UPDATE), "MERGE", false))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void onlyAnInsertAuthorizedMergeCanPublishAnInsertedSuffix() {
        var mixed = receipt(true, Privilege.UPDATE, Privilege.INSERT);
        JdbcCatalogWriteGuard.requireOrdinaryActions(mixed, "MERGE", true);
        JdbcCatalogWriteGuard.requireOrdinaryActions(mixed, "MERGE", false);
        assertThatThrownBy(() -> JdbcCatalogWriteGuard.requireOrdinaryActions(mixed, "UPDATE", true))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> JdbcCatalogWriteGuard.requireOrdinaryActions(
                receipt(true, Privilege.UPDATE), "MERGE", true)).isInstanceOf(SecurityException.class);
    }

    private static WriteAuthorizationReceipt receipt(boolean protectedRead, Privilege... writes) {
        var declaration = new WriteDeclarationSnapshot(TABLE, "ab".repeat(32), "ab".repeat(32), false);
        var permissions = new ArrayList<DeferredAuthorizationScope.TablePermission>();
        if (protectedRead) {
            permissions.add(new DeferredAuthorizationScope.TablePermission(TABLE, Set.of("id"), Privilege.SELECT,
                    AuthorizedReadMode.SECURITY_TRANSFORMED,
                    new DeferredAuthorizationScope.PolicySnapshot(Optional.empty(), Map.of("id", Optional.empty()))));
        }
        for (var write : writes) {
            permissions.add(new DeferredAuthorizationScope.TablePermission(TABLE, Set.of(), write,
                    AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty()));
        }
        return DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(permissions,
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
    }
}
