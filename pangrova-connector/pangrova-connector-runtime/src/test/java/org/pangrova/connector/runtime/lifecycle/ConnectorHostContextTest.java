package org.pangrova.connector.runtime.lifecycle;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority;
import org.pangrova.protocol.catalog.LanceSourceDefinitions;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.runtime.classloader.PluginClassLoader;
import org.pangrova.connector.runtime.enums.SharedPackagePolicy;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

import java.lang.reflect.Proxy;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConnectorHostContextTest {
    private static org.pangrova.connector.api.session.ConnectorSession session(
            java.util.Map<String, String> properties) {
        return new org.pangrova.connector.api.session.ConnectorSession() {
            @Override public String getUser() { return "reader"; }
            @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return Optional.empty();
            }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public java.util.Map<String, String> getProperties() { return properties; }
        };
    }

    @Test
    void privatePaimonInsertRetainsOnlyTheScopedSessionCheck() throws Exception {
        var host = Thread.currentThread().getContextClassLoader();
        var denied = new SecurityException("different statement");
        var calls = new AtomicInteger();
        var original = (ConnectorContext) Proxy.newProxyInstance(host,
                new Class<?>[] {PaimonServingCatalog.InsertContext.class, PaimonCompactionAuthority.Provider.class},
                (proxy, method, args) -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                    if (method.getName().equals("managedSourceCatalog")) return Optional.empty();
                    if (!method.getName().equals("requireSession")) throw new AssertionError(method);
                    calls.incrementAndGet();
                    throw denied;
                });
        var protocol = PaimonServingCatalog.class.getProtectionDomain().getCodeSource().getLocation();
        try (var plugin = new PluginClassLoader("paimon", new URL[] {protocol}, host,
                SharedPackagePolicy.NARROW.resolveSharedPackages(null))) {
            var scoped = ConnectorHostContext.capture(original, plugin);
            var type = plugin.loadClass(PaimonServingCatalog.InsertContext.class.getName());
            assertThat(type.isInstance(scoped)).isTrue();
            assertThat(scoped).isNotSameAs(original).isNotInstanceOf(PaimonCompactionAuthority.Provider.class);
            plugin.withContext(() -> {
                assertThat(scoped.managedSourceCatalog()).isEmpty();
                var initial = (PaimonServingCatalog.InsertContext) scoped;
                assertThatThrownBy(() -> initial.requireSession(null)).isSameAs(denied);
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(plugin);
                return null;
            });
            assertThat(calls).hasValue(1);
        }
    }

    @Test
    void btreeInvalidationLookupCrossesThePluginBoundaryWithoutPublicationAuthority() throws Exception {
        var host = Thread.currentThread().getContextClassLoader();
        var denied = new IllegalArgumentException("missing invalidation");
        var source = (ManagedSourceCatalog) Proxy.newProxyInstance(host,
                new Class<?>[] {ManagedSourceCatalog.class, LanceScalarIndexAuthority.class},
                (proxy, method, arguments) -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                    assertThat(method.getName()).isEqualTo("requireInvalidatedBtree");
                    assertThat(arguments[1]).isEqualTo("by_id");
                    throw denied;
                });
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
                return Optional.empty();
            }
            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() {
                return Optional.of(source);
            }
        };
        try (var format = new URLClassLoader(new URL[0], host)) {
            var scoped = ConnectorHostContext.capture(context, format);
            ConnectorServiceLease.withContext(format, () -> {
                var sdkSource = scoped.managedSourceCatalog().orElseThrow();
                assertThat(sdkSource).isInstanceOf(LanceSourceDefinitions.BtreeInvalidation.class)
                        .isNotInstanceOf(LanceScalarIndexAuthority.class);
                var read = (LanceSourceDefinitions.BtreeInvalidation) sdkSource;
                assertThatThrownBy(() -> read.requireInvalidatedBtree(null, "by_id")).isSameAs(denied);
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(format);
                return null;
            });
        }
    }

    @Test
    void managedTableCatalogAuthorityIsBorrowedAndStableAcrossCalls() throws Exception {
        var host = Thread.currentThread().getContextClassLoader();
        var calls = new AtomicInteger();
        var expected = new ManagedTableCatalogAuthority.Observation(true, List.of(), List.of());
        var port = (ManagedTableCatalogAuthority) Proxy.newProxyInstance(host,
                new Class<?>[] {ManagedTableCatalogAuthority.class}, (proxy, method, arguments) -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                    assertThat(method.getName()).isEqualTo("namespace");
                    assertThat(arguments[0]).isEqualTo(new ManagedTableCatalogAuthority.Actor("tenant", "alice"));
                    assertThat(arguments[1]).isEqualTo("raw");
                    calls.incrementAndGet();
                    return expected;
                });
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
                return Optional.empty();
            }
            @Override public Optional<ManagedTableCatalogAuthority> managedTableCatalogAuthority() {
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                return Optional.of(port);
            }
        };
        try (var plugin = new URLClassLoader(new URL[0], host)) {
            var scoped = ConnectorHostContext.capture(context, plugin);
            ConnectorServiceLease.withContext(plugin, () -> {
                var authority = scoped.managedTableCatalogAuthority().orElseThrow();
                assertThat(scoped.managedTableCatalogAuthority()).containsSame(authority);
                assertThat(authority.namespace(new ManagedTableCatalogAuthority.Actor("tenant", "alice"), "raw"))
                        .isSameAs(expected);
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(plugin);
                return null;
            });
        }
        assertThat(calls).hasValue(1);
    }

    @Test
    void externalMetadataPortRetainsTheOriginalHostContext() throws Exception {
        var host = Thread.currentThread().getContextClassLoader();
        var calls = new AtomicInteger();
        var table = new SchemaTableName("db", "events");
        var session = session(java.util.Map.of());
        var port = new ExternalSourceRegistrationService() {
            @Override public void register(org.pangrova.connector.api.session.ConnectorSession session,
                    SchemaTableName actual, String location, long version) {
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                assertThat(actual).isEqualTo(table);
                assertThat(location).isEqualTo("s3://fixture/external/events/metadata/v1.metadata.json");
                assertThat(version).isEqualTo(1);
                calls.incrementAndGet();
            }

            @Override public void unregister(org.pangrova.connector.api.session.ConnectorSession session,
                    SchemaTableName actual) {
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                assertThat(actual).isEqualTo(table);
                calls.incrementAndGet();
            }
        };
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
                return Optional.empty();
            }

            @Override public Optional<ExternalSourceRegistrationService> externalSourceRegistration() {
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                return Optional.of(port);
            }
        };
        try (var plugin = new URLClassLoader(new URL[0], host)) {
            var scoped = ConnectorHostContext.capture(context, plugin);
            ConnectorServiceLease.withContext(plugin, () -> {
                var external = scoped.externalSourceRegistration().orElseThrow();
                assertThat(scoped.externalSourceRegistration()).containsSame(external);
                external.register(session, table, "s3://fixture/external/events/metadata/v1.metadata.json", 1);
                external.unregister(session, table);
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(plugin);
                return null;
            });
        }
        assertThat(calls).hasValue(2);
    }

    @Test
    void borrowedPortsRetainHostContextAndNestedSynchronousSdkOperationsRetainFormatContext() throws Exception {
        ClassLoader host = Thread.currentThread().getContextClassLoader();
        var calls = new AtomicInteger();
        var deployment = new SourceCatalogDeployment("lake", "fixture", 1);
        var table = new SchemaTableName("db", "docs");
        byte[] fingerprint = new byte[32];
        var expectedFailure = new IllegalStateException("ordinary fixture cursor is closed");
        var originalSession = session(java.util.Map.of("tenant_id", "fixture"));
        var serving = (PaimonServingCatalog) Proxy.newProxyInstance(host, new Class<?>[] {PaimonServingCatalog.class},
                (proxy, method, arguments) -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                    calls.incrementAndGet();
                    assertThat(method.getName()).isEqualTo("tables");
                    assertThat(arguments[0]).isSameAs(originalSession);
                    assertThat(arguments[1]).isEqualTo("fixture");
                    return List.of(table);
                });
        var compaction = (PaimonCompactionAuthority) Proxy.newProxyInstance(host,
                new Class<?>[] {PaimonCompactionAuthority.class}, (proxy, method, arguments) -> {
                    throw new UnsupportedOperationException("No maintenance grant in this metadata-only fixture");
                });
        var source = (ManagedSourceCatalog) Proxy.newProxyInstance(host, new Class<?>[] {ManagedSourceCatalog.class,
                PaimonServingCatalog.Provider.class, PaimonCompactionAuthority.Provider.class,
                SourceExactClosureAuthority.class},
                (proxy, method, arguments) -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                    calls.incrementAndGet();
                    return switch (method.getName()) {
                        case "deployment" -> deployment;
                        case "paimonServingCatalog" -> serving;
                        case "paimonCompactionAuthority" -> compaction;
                        case "runOrdinaryIcebergMutation" -> {
                            assertThat(arguments[0]).isSameAs(table);
                            Object value = ((Supplier<?>) arguments[1]).get();
                            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                            yield value;
                        }
                        case "schemaExists" -> throw expectedFailure;
                        default -> throw new UnsupportedOperationException(method.getName());
                    };
                });
        var port = (NativeDatasetControlPlane) Proxy.newProxyInstance(host,
                new Class<?>[] {NativeDatasetControlPlane.class}, (proxy, method, arguments) -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                    calls.incrementAndGet();
                    assertThat(method.getName()).isEqualTo("schemaFingerprint");
                    assertThat(arguments[1]).isEqualTo(List.of());
                    return fingerprint;
                });
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                return Optional.of(port);
            }

            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() {
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                return Optional.of(source);
            }
        };
        try (var format = new URLClassLoader(new URL[0], host)) {
            var scoped = ConnectorHostContext.capture(context, format);
            ConnectorServiceLease.withContext(format, () -> {
                var sdkSource = scoped.managedSourceCatalog().orElseThrow();
                assertThat(scoped.managedSourceCatalog()).containsSame(sdkSource);
                assertThat(sdkSource.deployment()).isSameAs(deployment);
                assertThat(sdkSource).isInstanceOf(AcceptedSourceClosure.Lookup.class)
                        .isNotInstanceOf(SourceExactClosureAuthority.class);
                assertThat(sdkSource).isInstanceOf(PaimonServingCatalog.Provider.class)
                        .isInstanceOf(PaimonCompactionAuthority.Provider.class);
                var selected = ((PaimonServingCatalog.Provider) sdkSource).paimonServingCatalog();
                assertThat(selected.tables(originalSession, "fixture")).containsExactly(table);
                assertThat(((PaimonCompactionAuthority.Provider) sdkSource).paimonCompactionAuthority())
                        .isInstanceOf(PaimonCompactionAuthority.class);
                assertThat(sdkSource.runOrdinaryIcebergMutation(table, () -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(format);
                    return 17L;
                })).isEqualTo(17L);
                assertThat(scoped.nativeDatasetControlPlane().orElseThrow().schemaFingerprint(null, List.of()))
                        .isSameAs(fingerprint);
                assertThatThrownBy(() -> sdkSource.schemaExists("tenant", "db")).isSameAs(expectedFailure);
                assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(format);
                return null;
            });
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
            assertThat(calls).hasValue(7);
        }
    }

    @Test
    void absentHostPortsAndNullContextRemainAbsent() throws Exception {
        ClassLoader host = Thread.currentThread().getContextClassLoader();
        try (var format = new URLClassLoader(new URL[0], host)) {
            assertThat(ConnectorHostContext.capture(null, format)).isNull();
            var scoped = ConnectorHostContext.capture(Optional::empty, format);
            ConnectorServiceLease.withContext(format, () -> {
                assertThat(scoped.managedSourceCatalog()).isEmpty();
                assertThat(scoped.nativeDatasetControlPlane()).isEmpty();
                assertThat(scoped.externalSourceRegistration()).isEmpty();
                return null;
            });
        }
    }
}
