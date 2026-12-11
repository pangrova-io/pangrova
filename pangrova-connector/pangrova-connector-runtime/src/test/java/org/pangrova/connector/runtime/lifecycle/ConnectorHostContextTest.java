package org.pangrova.connector.runtime.lifecycle;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorContext;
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
    @Test
    void borrowedPortsRetainHostContextAndNestedSynchronousSdkOperationsRetainFormatContext() throws Exception {
        ClassLoader host = Thread.currentThread().getContextClassLoader();
        var calls = new AtomicInteger();
        var deployment = new SourceCatalogDeployment("lake", "fixture", 1);
        var table = new SchemaTableName("db", "docs");
        byte[] fingerprint = new byte[32];
        var expectedFailure = new IllegalStateException("ordinary fixture cursor is closed");
        var serving = (PaimonServingCatalog) Proxy.newProxyInstance(host, new Class<?>[] {PaimonServingCatalog.class},
                (proxy, method, arguments) -> {
                    assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(host);
                    calls.incrementAndGet();
                    assertThat(method.getName()).isEqualTo("tables");
                    return List.of(table);
                });
        var compaction = (PaimonCompactionAuthority) Proxy.newProxyInstance(host,
                new Class<?>[] {PaimonCompactionAuthority.class}, (proxy, method, arguments) -> {
                    throw new UnsupportedOperationException("No maintenance grant in this metadata-only fixture");
                });
        var source = (ManagedSourceCatalog) Proxy.newProxyInstance(host, new Class<?>[] {ManagedSourceCatalog.class,
                PaimonServingCatalog.Provider.class, PaimonCompactionAuthority.Provider.class},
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
                // Both existing actual provider capabilities must survive the shared root proxy.
                assertThat(sdkSource).isInstanceOf(PaimonServingCatalog.Provider.class)
                        .isInstanceOf(PaimonCompactionAuthority.Provider.class);
                var selected = ((PaimonServingCatalog.Provider) sdkSource).paimonServingCatalog();
                assertThat(selected.tables("fixture")).containsExactly(table);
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
                return null;
            });
        }
    }
}
