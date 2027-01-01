package org.pangrova.server.coordinator.bootstrap;

import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import static org.assertj.core.api.Assertions.assertThat;

/** Positive lifecycle plumbing only; the official Native observer and durable authority have separate fixtures. */
class ExternalLanceRegistryTest {
    private static final SchemaTableName TABLE = new SchemaTableName("db", "assets");
    private static final SourceTableKey KEY = new SourceTableKey("tenant", TABLE);
    private static final String LOCATION = "s3://fixture-bucket/external/assets";

    @Test
    void originalReferenceReplaysAndUnregistersWithoutManagedOwnership() {
        var current = new AtomicReference<ExternalSourceRegistration>();
        var invocations = new AtomicInteger();
        var registrations = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[] {ManagedSourceCatalog.class}, (unused, method, args) -> {
                    return switch (method.getName()) {
                        case "loadExternal" -> {
                            assertThat(args[0]).isEqualTo(KEY);
                            yield Optional.ofNullable(current.get());
                        }
                        case "unregisterExternal" -> {
                            assertThat(((ExternalSourceRegistration) args[0]).sameRegistration(current.get())).isTrue();
                            current.set(null);
                            yield null;
                        }
                        default -> throw new AssertionError("No other metadata or storage operation is permitted");
                    };
                });
        var catalog = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of(), "", Set.of("tenant"));
        var worker = new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        var now = Instant.now();
        var anchor = new ExecutionAnchor("external-registration-fixture", "owner", "incarnation", 1,
                now, now.plusSeconds(60));
        var budget = new ExternalLanceRegistry.ObservationBudget(1024, anchor.expiresAt().toEpochMilli(),
                "fixture-worker", worker, new ExternalLanceRegistry.OriginalOwner(anchor, () -> { }, () -> { }));
        var original = registry(catalog, registrations, current, invocations, budget);
        var session = session();
        original.register(session, TABLE, LOCATION, 7L);
        var first = current.get();
        original.register(session, TABLE, LOCATION, 7L);
        assertThat(current.get().sameRegistration(first)).isTrue();
        original.unregister(session, TABLE);
        assertThat(current.get()).isNull();
        original.register(session, TABLE, LOCATION, 7L);
        assertThat(current.get().registrationId()).isNotEqualTo(first.registrationId());
        assertThat(invocations.get()).isEqualTo(3);
        original.unregister(session, TABLE);
    }

    private static ExternalLanceRegistry registry(CatalogDescriptor catalog, ManagedSourceCatalog registrations,
            AtomicReference<ExternalSourceRegistration> current, AtomicInteger invocations,
            ExternalLanceRegistry.ObservationBudget budget) {
        var release = new ExternalLanceRegistry.ReleaseAuthority() {
            @Override public ExternalLanceRegistry.ObservationBudget requireRegistration(CatalogDescriptor descriptor,
                    ConnectorSession session, SourceTableKey key, String location, long version) {
                assertThat(key).isEqualTo(KEY);
                assertThat(location).isEqualTo(LOCATION);
                assertThat(version).isEqualTo(7L);
                return budget;
            }
            @Override public ExternalLanceRegistry.OriginalOwner requireUnregister(CatalogDescriptor descriptor,
                    ConnectorSession session, ExternalSourceRegistration expected) {
                assertThat(expected.sameRegistration(current.get())).isTrue();
                return budget.owner();
            }
        };
        return new ExternalLanceRegistry(catalog, registrations::loadExternal, release,
                (descriptor, session, request, owner) -> {
                owner.requireCurrent().run();
                invocations.incrementAndGet();
                assertThat(request.key()).isEqualTo(KEY);
                assertThat(request.workerId()).isEqualTo(budget.workerId());
                assertThat(request.workerIdentity()).isEqualTo(budget.workerIdentity());
                assertThat(request.byteBudget()).isEqualTo(budget.bytes());
                var registered = new ExternalSourceRegistration(request.key(), request.registrationId(),
                        request.datasetUri(), request.version(), new byte[32], new byte[32], new byte[] {1},
                        descriptor.revision());
                current.set(registered);
                owner.requireLocal().run();
                owner.requireCurrent().run();
                return registered;
            }, (registration, owner) -> {
                owner.requireLocal().run();
                registrations.unregisterExternal(registration);
            }, () -> { });
    }

    private static ConnectorSession session() {
        var owner = new ConnectorQueryAuthority() {
            @Override public String queryId() { return "external-registration-fixture"; }
            @Override public boolean isClosed() { return false; }
            @Override public void requireDrained() { }
            @Override public ConnectorQueryOperation enterOperation() { return () -> { }; }
        };
        return new ConnectorSession() {
            @Override public String getUser() { return "writer"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(owner); }
        };
    }
}
