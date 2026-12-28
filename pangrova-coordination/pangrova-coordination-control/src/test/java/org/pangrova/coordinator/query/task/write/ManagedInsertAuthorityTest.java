package org.pangrova.coordinator.query.task.write;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.execution.WritePolicyObservation;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class ManagedInsertAuthorityTest {
    private static final QualifiedTableName TARGET = new QualifiedTableName("lake", "sales", "orders");
    private static final WriteDeclarationSnapshot PLAIN = new WriteDeclarationSnapshot(TARGET,
            "11".repeat(32), WriteDeclarationSnapshot.generatedColumnsDigest(new byte[0]), false);

    @Test
    void onlyTheCompiledTargetAndInsertActionEnterTheReceipt() {
        var receipt = ManagedInsertAuthority.authorize(TARGET,
                new WritePolicyObservation(List.of(), Set.of(Privilege.INSERT), PLAIN));
        var policy = DeferredAuthorizationScopeCodec.decode(receipt.authorizationScope());
        assertEquals(PLAIN, receipt.declaration());
        assertEquals(List.of(new TablePermission(TARGET, Set.of(), Privilege.INSERT,
                AuthorizedReadMode.NONE, PolicySnapshot.empty())), policy.permissions());
        assertEquals(receipt, DeferredAuthorizationScopeCodec.decodeWriteReceipt(receipt.authorizationScope()));
        assertEquals(DeferredAuthorizationScopeCodec.sha256(policy), ManagedInsertAuthority.authorizationSha256(receipt));
    }

    @Test
    void noOtherWriteOrSourceReadsCanBorrowTheApproval() {
        var source = new TablePermission(TARGET, Set.of("id"), Privilege.SELECT,
                AuthorizedReadMode.RAW_READ, PolicySnapshot.empty());
        var generated = new WriteDeclarationSnapshot(TARGET, "11".repeat(32), "22".repeat(32), true);
        var insert = Set.of(Privilege.INSERT);
        var other = new QualifiedTableName("foreign", TARGET.schema(), TARGET.table());
        assertThrows(SecurityException.class, () -> ManagedInsertAuthority.authorize(other,
                new WritePolicyObservation(List.of(), insert, PLAIN)));
        assertThrows(SecurityException.class, () -> ManagedInsertAuthority.authorize(TARGET,
                new WritePolicyObservation(List.of(), Set.of(Privilege.INSERT, Privilege.DELETE), PLAIN)));
        assertThrows(SecurityException.class, () -> ManagedInsertAuthority.authorize(TARGET,
                new WritePolicyObservation(List.of(source), insert, PLAIN)));
        assertThrows(SecurityException.class, () -> ManagedInsertAuthority.authorize(TARGET,
                new WritePolicyObservation(List.of(), insert, generated)));
    }
}
