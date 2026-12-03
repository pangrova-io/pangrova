package org.pangrova.coordinator.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerNativeDatasetOperationsTest {
    @Test
    void publicationOperationsBorrowTheSameLiveAuthorityAndExactReceipts() {
        var data = receipts();
        var calls = new ArrayList<String>();
        byte[] requestDigest = data.invocation().requestSha256();
        byte[] responseDigest = new byte[32];
        byte[] joinedResponse = {1, 2, 3};
        var authority = catalog((name, args) -> {
            calls.add(name);
            assertThat(args[0]).isSameAs(data.reservation());
            return switch (name) {
                case "issuePreparation" -> {
                    assertThat(args).containsExactly(data.reservation(), 0, "",
                            data.invocation().workerEndpoint(), requestDigest);
                    yield data.invocation();
                }
                case "acknowledgePreparation" -> {
                    assertThat(args[1]).isSameAs(data.invocation());
                    assertThat(args[2]).isSameAs(responseDigest);
                    yield null;
                }
                case "registerJoinedObjects" -> {
                    assertThat(args[1]).isSameAs(data.publication());
                    assertThat(args[2]).isSameAs(data.page());
                    assertThat(args[3]).isSameAs(data.invocation());
                    assertThat(args[4]).isSameAs(joinedResponse);
                    yield null;
                }
                case "reserveCleanup" -> {
                    assertThat(args).hasSize(1);
                    yield Optional.of(data.cleanup());
                }
                case "completeCleanup" -> {
                    assertThat(args[1]).isSameAs(data.cleanup());
                    yield null;
                }
                default -> throw new AssertionError("Unexpected catalog operation: " + name);
            };
        });
        var operations = new WorkerNativeDatasetControl.SourcePublicationOperations(authority);
        assertThat(operations.issuePreparation(data.reservation(), 0, "",
                data.invocation().workerEndpoint(), requestDigest)).isSameAs(data.invocation());
        operations.acknowledgePreparation(data.reservation(), data.invocation(), responseDigest);
        operations.registerJoinedObjects(data.reservation(), data.publication(), data.page(),
                data.invocation(), joinedResponse);
        assertThat(operations.reserveCleanup(data.reservation())).containsSame(data.cleanup());
        operations.completeCleanup(data.reservation(), data.cleanup());
        assertThat(calls).containsExactly("issuePreparation", "acknowledgePreparation", "registerJoinedObjects",
                "reserveCleanup", "completeCleanup");
    }

    @Test
    void borrowedOperationPropagatesAuthorityFailureWithoutRetryOrReplacement() {
        var reservation = receipts().reservation();
        var refusal = new IllegalStateException("original owner rejected cleanup");
        var calls = new ArrayList<String>();
        var operations = new WorkerNativeDatasetControl.SourcePublicationOperations(catalog((name, args) -> {
            calls.add(name);
            assertThat(args[0]).isSameAs(reservation);
            throw refusal;
        }));
        assertThatThrownBy(() -> operations.reserveCleanup(reservation)).isSameAs(refusal);
        assertThat(calls).containsExactly("reserveCleanup");
    }

    @Test
    void publicConstructorKeepsTenantGuardAndEmptyCleanupUsesOneAuthorityCall() {
        var reservation = receipts().reservation();
        var calls = new ArrayList<String>();
        var authority = catalog((name, args) -> {
            calls.add(name);
            assertThat(name).isEqualTo("reserveCleanup");
            assertThat(args).containsExactly(reservation);
            return Optional.empty();
        });
        var catalog = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of(), "", Set.of("tenant"), "catalog-incarnation", 1);
        var dependencies = new WorkerNativeDatasetControl.Dependencies(
                () -> { throw new AssertionError("No worker discovery needed"); },
                () -> { throw new AssertionError("No journal needed"); },
                () -> { throw new AssertionError("No owner lookup needed"); },
                () -> { throw new AssertionError("No epoch needed"); });
        try (var client = new NativeDatasetControlClient("unused-test-credential")) {
            var control = new WorkerNativeDatasetControl(catalog, dependencies, client, authority);
            assertThatThrownBy(() -> control.cleanupSourceObjects(session("another-tenant"), reservation))
                    .isInstanceOf(SecurityException.class);
            assertThat(calls).isEmpty();
            control.cleanupSourceObjects(session("tenant"), reservation);
            assertThat(calls).containsExactly("reserveCleanup");
        }
    }

    private static ManagedSourceCatalog catalog(BiFunction<String, Object[], Object> operation) {
        return (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class}, (proxy, method, arguments) ->
                        operation.apply(method.getName(), arguments));
    }

    private static ConnectorSession session(String tenant) {
        return new ConnectorSession() {
            @Override public String getUser() { return "operator"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("data"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", tenant); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
    }

    /** These are validated test-only value objects, never inserted into a catalog or storage provider. */
    private static Receipts receipts() {
        String fingerprint = "a".repeat(64);
        String manifest = "_pangrova/prepared/" + fingerprint + ".manifest";
        String uri = "file:///managed/source";
        var key = new SourceTableKey("tenant", new SchemaTableName("data", "example"));
        var base = new SourceTableState(key, "table-identity", uri, 1, 1, 0, 0, new byte[32], new byte[] {1});
        var reservation = new SourcePublicationReservation(base, "execution-identity", fingerprint, manifest, Optional.empty());
        var invocation = new SourcePrepareInvocation(reservation.executionId(), fingerprint, "b".repeat(32),
                0, "", "http://127.0.0.1:1", new byte[32]);
        var objects = List.of(new SourceObjectPage.ObjectReference("data/example.lance", 10, SourceObjectPurpose.SOURCE));
        byte[] digest = SourceObjectPage.digest(objects);
        var page = new SourceObjectPage(0, "", objects, digest, true);
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-incarnation", 1),
                key.tenant(), base.tableId(), base.generation(), uri, 1, manifest,
                new byte[32], base.schemaSha256(), 1, "V1", fingerprint, 1);
        var publication = new PreparedSourcePublication(snapshot, 3, objects.size(), digest, "");
        var cleanup = new SourceCleanupBatch(reservation.executionId(), fingerprint, "c".repeat(32), uri, objects, digest);
        return new Receipts(reservation, invocation, publication, page, cleanup);
    }

    private record Receipts(SourcePublicationReservation reservation, SourcePrepareInvocation invocation,
            PreparedSourcePublication publication, SourceObjectPage page, SourceCleanupBatch cleanup) {}
}
