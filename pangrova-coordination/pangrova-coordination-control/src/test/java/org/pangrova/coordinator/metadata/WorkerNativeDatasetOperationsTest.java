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
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceOssBlobReadQualification;
import org.pangrova.protocol.catalog.LanceOssSelectedReadQualification;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerNativeDatasetOperationsTest {
    @Test
    void retainedOssMetadataDoesNotEscapeItsOriginalInstalledRelease() {
        var cohorts = Set.of("LANCE:OSS:SELECTED_PARTITION_V1:" + "a".repeat(64));
        var original = new LanceOssSelectedReadQualification(cohorts, "b".repeat(64), "c".repeat(64));
        var replacement = new LanceOssSelectedReadQualification(cohorts, "d".repeat(64), "c".repeat(64));
        var installed = new AtomicReference<>(Optional.of(original));
        assertThat(WorkerNativeDatasetControl.withCurrentOssSelectedRole(
                installed::get, original, () -> "page")).isEqualTo("page");
        assertThatThrownBy(() -> WorkerNativeDatasetControl.withCurrentOssSelectedRole(
                installed::get, original, () -> {
                    installed.set(Optional.of(replacement));
                    return "stale page";
                })).hasMessageContaining("no longer active");
        assertThatThrownBy(() -> WorkerNativeDatasetControl.withCurrentOssSelectedRole(
                installed::get, original, () -> {
                    throw new AssertionError("Obsolete release must not issue a scan");
                })).hasMessageContaining("no longer active");
        assertThatThrownBy(() -> WorkerNativeDatasetControl.withCurrentOssSelectedRole(
                installed::get, replacement, () -> {
                    installed.set(Optional.empty());
                    return "withdrawn page";
                })).hasMessageContaining("no longer active");
    }

    @Test
    void enrollmentEligibilityNeitherPinsNorReadsTheOriginalOssSource() {
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of(), "", Set.of("tenant"), "catalog-incarnation", 1);
        var enrolled = TestWorkerInfoBuilder.active("enrollment-reader", "reader.example", 8080, 9090);
        var registered = new AtomicReference<>(List.of(enrolled));
        var role = new AtomicReference<Optional<LanceOssSelectedReadQualification>>(Optional.empty());
        String member = "a".repeat(64);
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-incarnation", 1),
                "tenant", "table-identity", 1, "oss://bucket/warehouse/table", 1,
                "_pangrova/prepared/" + member + ".manifest", new byte[32], new byte[32],
                7, "V2", member, 1, "b".repeat(64));
        var dependencies = new WorkerNativeDatasetControl.Dependencies(registered::get,
                () -> { throw new AssertionError("Metadata eligibility must not issue a journal operation"); },
                () -> { throw new AssertionError("Metadata eligibility must not look up a task owner"); },
                () -> { throw new AssertionError("Metadata eligibility must not allocate a control epoch"); });
        var authority = catalog((name, args) -> { throw new AssertionError("Metadata eligibility must not pin"); });
        var exits = new java.util.concurrent.atomic.AtomicInteger();
        var closed = new java.util.concurrent.atomic.AtomicBoolean();
        var caller = session("tenant", Optional.of(new ConnectorQueryAuthority() {
            @Override public String queryId() { return "original-dataset-enrollment"; }
            @Override public boolean isClosed() { return closed.get(); }
            @Override public void requireDrained() { throw new AssertionError("Enrollment is still live"); }
            @Override public ConnectorQueryOperation enterOperation() {
                if (isClosed()) throw new IllegalStateException("Original enrollment closed");
                return exits::incrementAndGet;
            }
        }));
        try (var client = new NativeDatasetControlClient("unused-test-credential")) {
            var control = new WorkerNativeDatasetControl(descriptor, dependencies, client, authority);
            assertThat(control.retainedPartitionDeclarationWorker(caller, snapshot)).isEmpty();
            control.installQualifiedOssSelectedRead(role::get);
            assertThat(control.retainedPartitionDeclarationWorker(caller, snapshot)).isEmpty();
            var binding = CatalogExecutionBindingFactory.from(descriptor);
            var cohort = LanceOssSelectedReadQualification.cohort(snapshot, binding,
                    enrolled.workerExecutionIdentity());
            role.set(Optional.of(new LanceOssSelectedReadQualification(Set.of(cohort), "c".repeat(64),
                    Sha256Digests.sha256Hex(enrolled.capabilityInventory().toByteArray()))));
            var target = control.retainedPartitionDeclarationWorker(caller, snapshot).orElseThrow();
            assertThat(target.workerId()).isEqualTo(enrolled.workerId());
            assertThat(target.admissionDomainId()).isEqualTo(enrolled.workerExecutionIdentity().admissionDomainId());
            assertThat(target.incarnationId()).isEqualTo(enrolled.workerExecutionIdentity().incarnationId());
            assertThat(target.inventorySha256())
                    .isEqualTo(Sha256Digests.sha256Hex(enrolled.capabilityInventory().toByteArray()));
            assertThatThrownBy(() -> control.retainedPartitionDeclarationWorker(session("another-tenant"), snapshot))
                    .isInstanceOf(SecurityException.class)
                    .hasMessageContaining("catalog tenant is unauthorized");
            registered.set(List.of());
            assertThat(control.retainedPartitionDeclarationWorker(caller, snapshot)).isEmpty();
            closed.set(true);
            assertThatThrownBy(() -> control.retainedPartitionDeclarationWorker(caller, snapshot))
                    .hasMessageContaining("Original enrollment closed");
            assertThat(exits).hasValue(3);
        }
    }

    @Test
    void ordinaryScanDeadlineUsesTheRemainingStageTimeRatherThanASeparateRpcTimeout() {
        var budget = new org.pangrova.connector.api.metadata.SplitPlanningBudget(
                System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5), 10);
        long before = System.currentTimeMillis();
        long deadline = WorkerNativeDatasetControl.scanDeadline(budget);
        assertThat(deadline).isBetween(before, System.currentTimeMillis() + 5_000);
    }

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

    @Test
    void existingCatalogObservesItsLaterInstalledOriginalReadRole() {
        var catalog = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of(), "", Set.of("tenant"), "catalog-incarnation", 1);
        var enrolled = TestWorkerInfoBuilder.active("original-reader", "reader.example", 8080, 9090);
        var registered = new AtomicReference<List<WorkerInfo>>(List.of());
        var role = new AtomicReference<Optional<WorkerNativeDatasetControl.OriginalOssBlobReader>>(Optional.empty());
        var dependencies = new WorkerNativeDatasetControl.Dependencies(registered::get,
                () -> { throw new AssertionError("No journal needed"); },
                () -> { throw new AssertionError("No owner lookup needed"); },
                () -> { throw new AssertionError("No epoch needed"); });
        var authority = catalog((name, args) -> { throw new AssertionError("No source operation needed"); });
        try (var client = new NativeDatasetControlClient("unused-test-credential")) {
            var control = new WorkerNativeDatasetControl(catalog, dependencies, client, authority,
                    reference -> { throw new AssertionError("No secret resolution needed"); },
                    Optional.empty(), Optional.empty(), Optional.empty(), role::get, Optional::empty);

            // Metadata-only positive fixture: the trusted role owner installs after catalog discovery.
            registered.set(List.of(enrolled));
            var accepted = new LanceOssBlobReadQualification("a".repeat(64),
                    Sha256Digests.sha256Hex(enrolled.capabilityInventory().toByteArray()));
            role.set(Optional.of(new WorkerNativeDatasetControl.OriginalOssBlobReader(enrolled, accepted)));
            assertThat(control.currentOriginalOssBlobReadWorker()).isSameAs(enrolled);

            // A later ordinary membership refresh preserves the exact admitted identity.
            var refreshed = TestWorkerInfoBuilder.active("original-reader", "reader.example", 8080, 9090);
            registered.set(List.of(refreshed));
            assertThat(control.currentOriginalOssBlobReadWorker()).isSameAs(refreshed);
        }
    }

    @Test
    void privateReadReceiptsUseTheOriginalLiveAuthorityWithoutIssuingAWorkerTask() {
        String root = "s3://bucket/warehouse/example.lance";
        String scope = "b".repeat(64);
        String fingerprint = "a".repeat(64);
        String manifest = "_pangrova/prepared/" + fingerprint + ".manifest";
        String manifestSha = "c".repeat(64);
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-incarnation", 1),
                "tenant", "table-identity", 1, root, 1, manifest, HexFormat.of().parseHex(manifestSha),
                new byte[32], 7, "V2", fingerprint, 1, scope);
        var identity = SourceRetentionIdentity.from(snapshot);
        var requirements = new NativeDatasetReadReceiptPort.Requirements(identity, 3, 4,
                List.of(new NativeDatasetReadReceiptPort.ObjectRequirement("data/example.lance", 10)));
        // These are test-only values for forwarding semantics; the actual publishing service receipt
        // selection integration verifies the original durable accepted closure separately.
        var manifestReceipt = new CatalogObjectMembership.ExactReceipt(root + "/" + manifest,
                new ExactObjectRevision(StorageType.S3, scope, "warehouse/example.lance/" + manifest, "m1", 7),
                manifestSha);
        var dataReceipt = new CatalogObjectMembership.ExactReceipt(root + "/data/example.lance",
                new ExactObjectRevision(StorageType.S3, scope, "warehouse/example.lance/data/example.lance", "d1", 10),
                "d".repeat(64));
        var exactScope = new CatalogObjectMembership.Scope(scope, root);
        String digest = CatalogObjectMembership.verifyExact(exactScope, requirements.required(snapshot).iterator(),
                List.of(dataReceipt).iterator()).digest(exactScope);
        var selected = new SourceExactClosureAuthority.SelectedMembers(
                new AcceptedSourceClosure(identity, manifestReceipt, 1, digest), List.of(dataReceipt), digest);
        var calls = new ArrayList<String>();
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class, SourceExactClosureAuthority.class},
                (proxy, method, arguments) -> {
                    calls.add(method.getName());
                    assertThat(method.getName()).isEqualTo("selectAcceptedExactMembers");
                    assertThat(arguments[0]).isSameAs(snapshot);
                    assertThat(arguments[1]).isEqualTo(requirements.required(snapshot));
                    return selected;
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
            // Ordinary startup has no separately verified generated-value release; no worker discovery occurs.
            assertThat(control.generatedValueSourceFields(session("tenant"), snapshot,
                    org.pangrova.connector.api.metadata.SplitPlanningBudget.standard())).isEmpty();
            var actual = control.hydrateReadReceipts(session("tenant"), snapshot, requirements);
            assertThat(actual.selected()).isSameAs(selected);
            assertThat(actual.requirements()).isSameAs(requirements);
        }
        assertThat(calls).containsExactly("selectAcceptedExactMembers");
    }

    private static ManagedSourceCatalog catalog(BiFunction<String, Object[], Object> operation) {
        return (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class}, (proxy, method, arguments) ->
                        operation.apply(method.getName(), arguments));
    }

    private static ConnectorSession session(String tenant) {
        return session(tenant, Optional.empty());
    }

    private static ConnectorSession session(String tenant, Optional<ConnectorQueryAuthority> owner) {
        return new ConnectorSession() {
            @Override public String getUser() { return "operator"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("data"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", tenant); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return owner; }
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
