package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.connector.api.clustering.ClusteringCapability;
import org.pangrova.connector.api.clustering.ClusteringMaintenance;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.data.ConnectorPageSource;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.ConnectorIndexCapabilities;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotPinProvider;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.metadata.AnalyzeStatisticsCollector;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.ConnectorSystemTable;
import org.pangrova.connector.api.metadata.CopyFilePublicationMetadata;
import org.pangrova.connector.api.metadata.DistributedWritePublicationMetadata;
import org.pangrova.connector.api.metadata.DistributedWriteStagingCleanup;
import org.pangrova.connector.api.metadata.IncrementalScanCapability;
import org.pangrova.connector.api.metadata.NativePhysicalWriteProvider;
import org.pangrova.connector.api.metadata.TableProcedure;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.runtime.classloader.PluginClassLoader;

import java.io.InputStream;
import java.io.OutputStream;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;

/**
 * One catalog's owner scope for executable SPI services returned by an isolated plugin.
 *
 * <p>Exposes only shared, explicitly listed service interfaces and preserves optional capabilities
 * implemented by the actual delegate. Format-owned handles and data values remain unchanged.
 * Each executable service invocation, deferred discovery and resource close restores its
 * caller's thread context even on failure. The proxy cache is weak in both directions so a
 * query-owned service is not retained for the catalog's lifetime.</p>
 */
final class ConnectorInvocationScope {
    private static final List<Class<?>> SERVICES = List.of(
            Connector.class,
            ConnectorMetadata.class, CopyFilePublicationMetadata.class, DistributedWritePublicationMetadata.class,
            DistributedWriteStagingCleanup.class, AnalyzeStatisticsCollector.class, ConnectorSystemTable.class,
            TableProcedure.class,
            ConnectorSplitManager.class, ConnectorSplitSource.class,
            ConnectorPageSinkProvider.class, ConnectorPageSink.class, ConnectorCdcPageSink.class,
            ColumnarPageSink.class,
            ConnectorPageSourceProvider.class, ConnectorPageSource.class, ConnectorOutputHandleCodec.class,
            NativePhysicalWriteProvider.class, IncrementalScanCapability.class,
            SourceProvider.class, ConnectorIndexCapabilities.class, FileSystemAccessor.class, ColumnValueReader.class,
            ColumnValueReader.RowCursor.class, SnapshotAwareMetadata.class, SnapshotPinProvider.class,
            NativeIndexEvaluator.class, ClusteringCapability.class, ClusteringMaintenance.class,
            CompactionMaintenance.class);
    private static final Set<Class<?>> SERVICE_TYPES = Set.copyOf(SERVICES);

    private final PluginClassLoader loader;
    private final ReferenceQueue<Object> retired = new ReferenceQueue<>();
    private final Map<IdentityKey, WeakReference<Object>> proxies = new HashMap<>();

    ConnectorInvocationScope(PluginClassLoader loader) {
        this.loader = Objects.requireNonNull(loader, "loader");
    }

    Connector connector(Connector delegate) {
        return (Connector) service(Objects.requireNonNull(delegate, "connector"));
    }

    private synchronized Object service(Object value) {
        if (value == null || argument(value) != value) {
            return value;
        }
        // One service may provide several distinct published capabilities (e.g. write publication
        // in addition to metadata). A generic metadata-only wrapper would erase those capabilities.
        var interfaces = SERVICES.stream().filter(type -> type.isInstance(value)).toArray(Class<?>[]::new);
        if (interfaces.length == 0) {
            return value;
        }
        IdentityKey stale;
        while ((stale = (IdentityKey) retired.poll()) != null) {
            proxies.remove(stale);
        }
        var key = new IdentityKey(value, retired);
        var reference = proxies.get(key);
        var existing = reference == null ? null : reference.get();
        if (existing != null) {
            return existing;
        }
        Object proxy = Proxy.newProxyInstance(Connector.class.getClassLoader(), interfaces,
                new ScopedService(value));
        proxies.put(key, new WeakReference<>(proxy));
        return proxy;
    }

    private Object result(Method method, Object value) {
        if (value instanceof ConnectorReadDiscovery discovery) {
            // The standard metadata contract returns itself together with lazy callbacks.
            // Reuse the same scoped metadata identity, not the raw plugin reference.
            return new ConnectorReadDiscovery((ConnectorMetadata) service(discovery.metadata()), discovery.handle(),
                    (session, selector, check) -> bindDiscovery(discovery, session, selector, check),
                    (type, name) -> loader.withContext(() -> discovery.referenceSnapshot().apply(type, name)));
        }
        if (value instanceof InputStream stream && method.getReturnType() == InputStream.class) {
            return ConnectorStreams.input(loader, stream);
        }
        if (value instanceof OutputStream stream && method.getReturnType() == OutputStream.class) {
            return ConnectorStreams.output(loader, stream);
        }
        if (value instanceof Optional<?> optional) {
            return optional.map(this::service);
        }
        if (method.getName().equals("listTableProcedures") && value instanceof List<?> list) {
            var procedures = new ArrayList<TableProcedure>(list.size());
            for (Object procedure : list) {
                procedures.add((TableProcedure) service(procedure));
            }
            return List.copyOf(procedures);
        }
        return SERVICE_TYPES.contains(method.getReturnType()) ? service(value) : value;
    }

    private ConnectorReadSelection bindDiscovery(ConnectorReadDiscovery discovery, ConnectorSession session,
            ConnectorTableHandle selector, Consumer<Optional<TableIdentity>> check) {
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        Consumer<Optional<TableIdentity>> scopedCheck = check == null ? null : identity -> {
            // This callback belongs to the host caller, not to the plugin's SDK.
            Thread thread = Thread.currentThread();
            ClassLoader previous = thread.getContextClassLoader();
            thread.setContextClassLoader(caller);
            try {
                check.accept(identity);
            } finally {
                thread.setContextClassLoader(previous);
            }
        };
        return loader.withContext(() -> discovery.binder().bind(session, selector, scopedCheck));
    }

    private Object argument(Object value) {
        if (value != null && Proxy.isProxyClass(value.getClass())
                && Proxy.getInvocationHandler(value) instanceof ScopedService scoped
                && scoped.owner() == this) {
            // Connectors may perform identity comparisons between their original metadata
            // and split manager. Only unwrap services owned by this exact catalog.
            return scoped.delegate;
        }
        return value;
    }

    private final class ScopedService implements InvocationHandler {
        private final Object delegate;

        ScopedService(Object delegate) {
            this.delegate = delegate;
        }

        ConnectorInvocationScope owner() {
            return ConnectorInvocationScope.this;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] arguments) throws Throwable {
            if (method.getDeclaringClass() == Object.class) {
                if (method.getName().equals("equals")) {
                    return proxy == arguments[0];
                }
                if (method.getName().equals("hashCode")) {
                    return System.identityHashCode(proxy);
                }
            }
            return invokeService(method, arguments);
        }

        private Object invokeService(Method method, Object[] arguments) throws Throwable {
            try {
                return loader.withContext(() -> {
                    try {
                        Object[] unwrapped = arguments == null ? null : arguments.clone();
                        if (unwrapped != null) {
                            for (int index = 0; index < unwrapped.length; index++) {
                                unwrapped[index] = argument(unwrapped[index]);
                            }
                        }
                        return result(method, method.invoke(delegate, unwrapped));
                    } catch (InvocationTargetException failure) {
                        throw new InvocationFailure(failure.getCause());
                    } catch (IllegalAccessException failure) {
                        throw new IllegalStateException("Cannot invoke shared connector SPI " + method, failure);
                    }
                });
            } catch (InvocationFailure failure) {
                throw failure.getCause();
            }
        }
    }

    private static final class InvocationFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        InvocationFailure(Throwable cause) {
            super(cause);
        }
    }

    private static final class IdentityKey extends WeakReference<Object> {
        private final int hash;

        IdentityKey(Object value, ReferenceQueue<Object> retired) {
            super(value, retired);
            this.hash = System.identityHashCode(value);
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            Object value = get();
            return value != null && other instanceof IdentityKey key && key.get() == value;
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }
}
