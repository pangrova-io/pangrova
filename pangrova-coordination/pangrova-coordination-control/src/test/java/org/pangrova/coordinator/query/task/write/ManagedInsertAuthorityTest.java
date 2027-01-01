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
    void onlyAnExactModelCohortCanEnterGeneratedInsertReceipts() {
        var model = new org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot(
                "vec", "incarnation", 3, "release", "33".repeat(32));
        var generated = new WriteDeclarationSnapshot(TARGET, "11".repeat(32), "22".repeat(32), true);
        var observed = new WritePolicyObservation(List.of(), Set.of(Privilege.INSERT), generated);
        var source = Optional.of(new TablePermission(TARGET, Set.of("text"), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(), java.util.Map.of("text", Optional.empty()))));
        assertThrows(SecurityException.class, () ->
                ManagedInsertAuthority.authorize(TARGET, observed, List.of(model), Optional.empty()));
        var receipt = ManagedInsertAuthority.authorize(TARGET, observed, List.of(model), source);
        var scope = DeferredAuthorizationScopeCodec.decode(receipt.authorizationScope());
        assertEquals(List.of(model), scope.definitionSnapshot().orElseThrow().models());
        assertEquals(generated, receipt.declaration());
        assertThrows(IllegalArgumentException.class, () ->
                ManagedInsertAuthority.authorize(TARGET, observed, List.of(model, model), source));
        assertThrows(SecurityException.class, () -> ManagedInsertAuthority.authorize(TARGET,
                new WritePolicyObservation(List.of(), Set.of(Privilege.INSERT), PLAIN), List.of(model), source));
    }

    @Test
    void aRefreshRequiresOneExactReadAndCannotBorrowLiteralInsertRights() {
        var source = new QualifiedTableName("lake", "raw", "values");
        var fields = Set.of("id");
        var read = new TablePermission(source, fields, Privilege.SELECT, AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(), java.util.Map.of("id", Optional.empty())));
        var observation = new WritePolicyObservation(List.of(read), Set.of(Privilege.INSERT), PLAIN);
        var receipt = ManagedInsertAuthority.authorizeRefresh(TARGET, source, fields, observation);
        var policy = DeferredAuthorizationScopeCodec.decode(receipt.authorizationScope());
        assertEquals(PLAIN, receipt.declaration());
        assertEquals(2, policy.permissions().size());
        assertEquals(1, policy.permissions().stream().filter(read::equals).count());
        assertThrows(SecurityException.class, () -> ManagedInsertAuthority.authorize(TARGET, observation));
        assertThrows(SecurityException.class, () ->
                ManagedInsertAuthority.authorizeRefresh(TARGET, source, Set.of("hidden"), observation));
        assertThrows(SecurityException.class, () ->
                ManagedInsertAuthority.authorizeRefresh(TARGET, TARGET, fields, observation));
        var raw = new TablePermission(source, fields, Privilege.SELECT, AuthorizedReadMode.RAW_READ,
                PolicySnapshot.empty());
        var masked = new TablePermission(source, fields, Privilege.SELECT, AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(), java.util.Map.of("id", Optional.of("NULL"))));
        var filtered = new TablePermission(source, fields, Privilege.SELECT, AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.of("id > 0"), java.util.Map.of("id", Optional.empty())));
        for (var reads : List.of(List.of(raw), List.of(masked), List.of(filtered), List.of(read, read))) {
            var changed = new WritePolicyObservation(reads, Set.of(Privilege.INSERT), PLAIN);
            assertThrows(SecurityException.class, () ->
                    ManagedInsertAuthority.authorizeRefresh(TARGET, source, fields, changed));
        }
    }

    @Test
    void retainedMediaSelectMustBeTheOneCompiledUnmaskedField() {
        var read = new TablePermission(TARGET, Set.of("payload"), Privilege.SELECT, AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(), java.util.Map.of("payload",Optional.empty())));
        var observed = new WritePolicyObservation(List.of(read), Set.of(Privilege.INSERT), PLAIN);
        var receipt=ManagedInsertAuthority.authorizeOriginalMedia(TARGET,"payload",observed);
        var decoded=DeferredAuthorizationScopeCodec.decode(receipt.authorizationScope());
        assertEquals(2,decoded.permissions().size());
        assertEquals(1,decoded.permissions().stream().filter(read::equals).count());
        assertThrows(SecurityException.class,()->ManagedInsertAuthority.authorize(TARGET,observed));
        assertThrows(SecurityException.class,()->ManagedInsertAuthority.authorizeOriginalMedia(TARGET,"other",observed));
        var masked = new TablePermission(TARGET,Set.of("payload"),Privilege.SELECT,AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(),java.util.Map.of("payload",Optional.of("NULL"))));
        assertThrows(SecurityException.class,()->ManagedInsertAuthority.authorizeOriginalMedia(TARGET,"payload",
                new WritePolicyObservation(List.of(masked),Set.of(Privilege.INSERT),PLAIN)));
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
