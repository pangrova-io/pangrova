package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.connector.api.clustering.ClusteringMaintenance;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.data.ColumnarPageSink;
import org.pangrova.connector.api.data.MutationPageSink;
import org.pangrova.connector.api.data.ConnectorCdcPageSink;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.data.ConnectorPageSource;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.CommitListener;
import org.pangrova.connector.api.metadata.ConnectorIndexCapabilities;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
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
import org.pangrova.connector.api.metadata.OfficialIndexPublicationMetadata;
import org.pangrova.connector.api.metadata.ScalarIndexPublicationMetadata;
import org.pangrova.connector.api.metadata.RealtimeCdcTableInitialization;
import org.pangrova.connector.api.metadata.RealtimeCdcWriteMetadata;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.metadata.TableProcedure;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.plugin.Connector;

import java.io.IOException;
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
import java.util.function.IntFunction;
import java.util.function.Supplier;
import org.pangrova.connector.runtime.lifecycle.exception.InvocationFailure;

/**
 * One catalog's owner scope for executable SPI services returned by an isolated plugin.
 *
 * <p>Exposes only shared, explicitly listed service interfaces and preserves optional capabilities
 * implemented by the actual delegate. Format-owned handles and data values remain unchanged.
 * Each executable service invocation, deferred discovery and resource close restores its
 * caller's thread context even on failure. Executable callbacks and resources retain the
 * catalog until they have drained. The proxy cache remains weak in both directions; only the
 * explicitly caller-owned, not-yet-released resources are retained by the lifetime.</p>
 */
final class ConnectorInvocationScope {
    private static final List<Class<?>> SERVICES = List.of(
            Connector.class,
            ConnectorMetadata.class, CopyFilePublicationMetadata.class, DistributedWritePublicationMetadata.class,
            DistributedWriteStagingCleanup.class, AnalyzeStatisticsCollector.class, ConnectorSystemTable.class,
            TableProcedure.class,
            ConnectorSplitManager.class, ConnectorSplitSource.class,
            ConnectorPageSinkProvider.class, ConnectorPageSink.class, ConnectorCdcPageSink.class,
            ColumnarPageSink.class, MutationPageSink.class,
            ConnectorPageSourceProvider.class, ConnectorPageSource.class, ConnectorOutputHandleCodec.class,
            NativePhysicalWriteProvider.class, IncrementalScanCapability.class,
            SourceProvider.class, ConnectorIndexCapabilities.class, FileSystemAccessor.class, ColumnValueReader.class,
            ColumnValueReader.RowCursor.class, SnapshotAwareMetadata.class, SnapshotPinProvider.class,
            RetainedGenerationOutput.class, ExternalSourceRegistrationService.class,
            RealtimeCdcTableInitialization.class, RealtimeCdcWriteMetadata.class,
            OfficialIndexPublicationMetadata.class, ScalarIndexPublicationMetadata.class,
            NativeIndexEvaluator.class, ClusteringMaintenance.class,
            CompactionMaintenanceProvider.class, CompactionMaintenance.class,
            CompactionMaintenance.PlanPageSource.class, CompactionMaintenance.PlanPageCursor.class);
    private static final Set<Class<?>> SERVICE_TYPES = Set.copyOf(SERVICES);

    private final ClassLoader loader;
    private final ClassLoader proxyLoader;
    private final List<Class<?>> services;
    private final Set<Class<?>> serviceTypes;
    private final Runnable releaseCatalog;
    private final ConnectorCatalogLifetime lifetime = new ConnectorCatalogLifetime();
    private final ReferenceQueue<Object> retired = new ReferenceQueue<>();
    private final Map<IdentityKey, WeakReference<Object>> proxies = new HashMap<>();

    ConnectorInvocationScope(ClassLoader loader, Runnable releaseCatalog) {
        this(loader, releaseCatalog, null);
    }

    ConnectorInvocationScope(ClassLoader loader, Runnable releaseCatalog, Class<?> contract) {
        this.loader = Objects.requireNonNull(loader, "loader");
        this.releaseCatalog = Objects.requireNonNull(releaseCatalog, "releaseCatalog");
        // This additional shared interface is exactly the service selected by the host
        // inventory, not an arbitrary package or implementation class.
        if (contract != null && contract.isInterface() && !SERVICE_TYPES.contains(contract)) {
            var interfaces = new ArrayList<>(SERVICES);
            interfaces.add(contract);
            services = List.copyOf(interfaces);
            serviceTypes = Set.copyOf(interfaces);
        } else {
            services = SERVICES;
            serviceTypes = SERVICE_TYPES;
        }
        proxyLoader = contract == null || contract.getClassLoader() == null
                ? Connector.class.getClassLoader() : contract.getClassLoader();
    }

    Connector connector(Connector delegate) {
        return (Connector) service(Objects.requireNonNull(delegate, "connector"));
    }

    <T> T scopedService(Class<T> contract, T delegate) {
        if (!serviceTypes.contains(contract)) {
            throw new IllegalArgumentException("Expected one shared service interface");
        }
        return contract.cast(service(Objects.requireNonNull(delegate, "service")));
    }

    ConnectorPageSinkProvider pageSinkProvider(ConnectorPageSinkProvider delegate) {
        return (ConnectorPageSinkProvider) service(Objects.requireNonNull(delegate, "pageSinkProvider"));
    }

    /** A leased format service cannot release its installation before its nested resources join. */
    void closeServiceScope() {
        if (lifetime.beginShutdown()) lifetime.finishShutdown(true);
    }

    private synchronized Object service(Object value) {
        if (value == null || argument(value) != value) {
            return value;
        }
        // One service may provide several distinct published capabilities (e.g. write publication
        // in addition to metadata). A generic metadata-only wrapper would erase those capabilities.
        var interfaces = services.stream().filter(type -> type.isInstance(value)).toArray(Class<?>[]::new);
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
        Object proxy = Proxy.newProxyInstance(proxyLoader, interfaces,
                new ScopedService(value, ownsResource(value) ? lifetime.own(value) : null));
        proxies.put(key, new WeakReference<>(proxy));
        return proxy;
    }

    private static boolean ownsResource(Object value) {
        return value instanceof ConnectorPageSink || value instanceof ConnectorPageSource
                || value instanceof ConnectorSplitSource || value instanceof FileSystemAccessor
                || value instanceof ColumnValueReader || value instanceof ColumnValueReader.RowCursor
                || value instanceof CompactionMaintenance.PlanPageCursor;
    }

    private Object result(Method method, Object value) {
        if (value instanceof ConnectorReadDiscovery discovery) {
            // The standard metadata contract returns itself together with lazy callbacks.
            // Reuse the same scoped metadata identity, not the raw plugin reference.
            return new ConnectorReadDiscovery((ConnectorMetadata) service(discovery.metadata()), discovery.handle(),
                    (session, selector, check) -> bindDiscovery(discovery, session, selector, check),
                    (type, name) -> {
                        if (discovery.externalBinder().isPresent()) {
                            throw new UnsupportedOperationException(
                                    "External read requires its explicit frozen version");
                        }
                        return invokeDeferred(() -> discovery.referenceSnapshot().apply(type, name));
                    }, discovery.externalBinder().map(this::scopedExternalBinder));
        }
        if (value instanceof InputStream stream && method.getReturnType() == InputStream.class) {
            return ConnectorStreams.input(loader, stream, lifetime.own(stream));
        }
        if (value instanceof OutputStream stream && method.getReturnType() == OutputStream.class) {
            return ConnectorStreams.output(loader, stream, lifetime.own(stream));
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
        return serviceTypes.contains(method.getReturnType()) ? service(value) : value;
    }

    private <T> T invokeDeferred(Supplier<T> call) {
        return invokeInScope(loader, call);
    }

    private <T> T invokeInScope(ClassLoader context, Supplier<T> call) {
        lifetime.enter();
        try {
            return ConnectorServiceLease.withContext(context, call);
        } finally {
            lifetime.exit();
        }
    }

    private ConnectorReadSelection bindDiscovery(ConnectorReadDiscovery discovery, ConnectorSession session,
            ConnectorTableHandle selector, Consumer<Optional<TableIdentity>> check) {
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        Consumer<Optional<TableIdentity>> scopedCheck = check == null ? null : identity ->
                invokeCallback(caller, () -> check.accept(identity));
        return invokeDeferred(() -> discovery.binder().bind(session, selector, scopedCheck));
    }

    private ConnectorReadDiscovery.ExternalBinder scopedExternalBinder(ConnectorReadDiscovery.ExternalBinder binder) {
        return (session, selector, authorized, check) -> {
            var caller = Thread.currentThread().getContextClassLoader();
            java.util.Objects.requireNonNull(authorized, "External read requires its original SELECT check");
            java.util.Objects.requireNonNull(check, "External read requires its original identity check");
            return invokeDeferred(() -> binder.bind(session, selector,
                    (current, table) -> invokeCallback(caller, () -> authorized.require(current, table)),
                    identity -> invokeCallback(caller, () -> check.accept(identity))));
        };
    }

    private CommitListener commitListener(CommitListener listener, ClassLoader caller) {
        return event -> invokeCallback(caller, () -> listener.onCommit(event));
    }

    private <T> Consumer<T> hostVisitor(Consumer<T> visitor, ClassLoader caller) {
        return page -> invokeCallback(caller, () -> visitor.accept(page));
    }

    private Object scopedArgument(Method method, Object value, ClassLoader caller) {
        Object delegate = argument(value);
        if (delegate instanceof CommitListener listener && method.getName().equals("registerCommitListener")) {
            return commitListener(listener, caller);
        }
        if (delegate instanceof IntFunction<?> actions
                && method.getDeclaringClass() == MutationPageSink.class
                && method.getName().equals("appendMutationBatch")) {
            // The synchronous row action is decoded by the original host Arrow owner.
            // Only its callback changes context; the private sink resumes in the format loader.
            return (IntFunction<?>) row -> invokeInScope(caller, () -> actions.apply(row));
        }
        if (delegate instanceof Runnable checkpoint && usesScopedCheckpoint(method)) {
            return (Runnable) () -> invokeCallback(caller, checkpoint);
        }
        if (delegate instanceof ClusteringMaintenance.StageDispatcher dispatcher
                && method.getDeclaringClass() == ClusteringMaintenance.class
                && method.getName().equals("rewrite")) {
            return hostClusteringDispatcher(dispatcher, caller);
        }
        if (delegate instanceof Consumer<?> visitor
                && method.getDeclaringClass() == CompactionMaintenance.PlanPageSource.class
                && method.getName().equals("visit")) {
            return hostVisitor(visitor, caller);
        }
        if (delegate instanceof CompactionMaintenance.SettlementSource settlements
                && method.getDeclaringClass() == CompactionMaintenance.class
                && method.getName().equals("publish")) {
            return hostCompactionSettlements(settlements, caller);
        }
        return delegate;
    }

    private static boolean usesScopedCheckpoint(Method method) {
        Class<?> owner = method.getDeclaringClass();
        if (owner == CompactionMaintenance.PlanPageCursor.class) {
            return method.getName().equals("next");
        }
        if (owner == ClusteringMaintenance.class) {
            return switch (method.getName()) {
                case "setOrder", "stage", "rewrite", "reconcile" -> true;
                default -> false;
            };
        }
        if (owner != CompactionMaintenance.class) return false;
        return switch (method.getName()) {
            case "plan", "nextPage", "planPages", "openPlanCursor", "stage", "completeNoRewrite", "publish" -> true;
            default -> false;
        };
    }

    private CompactionMaintenance.SettlementSource hostCompactionSettlements(
            CompactionMaintenance.SettlementSource settlements, ClassLoader caller) {
        // The host reopens the original ordered settlement pages. Their synchronous
        // format-owned consumer must return to the private SDK before it reads them.
        return visitor -> invokeCallback(caller, () -> settlements.visit(
                settlement -> invokeCallback(loader, () -> visitor.accept(settlement))));
    }

    private ClusteringMaintenance.StageDispatcher hostClusteringDispatcher(
            ClusteringMaintenance.StageDispatcher dispatcher, ClassLoader caller) {
        // The host stages through its Worker transport, while the nested checkpoint
        // originates in the format and must reenter the format's context.
        return (revision, checkpoint) -> invokeInScope(caller, () -> dispatcher.stage(revision,
                checkpoint == null ? null : () -> invokeCallback(loader, checkpoint)));
    }

    private void invokeCallback(ClassLoader context, Runnable call) {
        invokeInScope(context, () -> {
            call.run();
            return null;
        });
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
        private final ConnectorCatalogLifetime.Resource resource;

        ScopedService(Object delegate, ConnectorCatalogLifetime.Resource resource) {
            this.delegate = delegate;
            this.resource = resource;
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
            if (method.getDeclaringClass() == Connector.class && method.getName().equals("shutdown")) {
                return shutdown(method, arguments);
            }
            if (resource != null) {
                return invokeResource(method, arguments);
            }
            lifetime.enter();
            try {
                return invokeService(method, arguments);
            } finally {
                lifetime.exit();
            }
        }

        private Object invokeResource(Method method, Object[] arguments) throws Throwable {
            if (delegate instanceof ColumnValueReader.RowCursor && method.getName().equals("isDrained")) {
                if (resource.isReleased()) return true;
                if (resource.isDraining()) return false;
            }
            boolean close = method.getName().equals("close") && method.getParameterCount() == 0;
            if (!resource.enter(close)) return null;
            boolean success = false;
            try {
                Object value = invokeService(method, arguments);
                success = true;
                return value;
            } finally {
                resource.exit(close, success);
            }
        }

        private Object shutdown(Method method, Object[] arguments) throws Throwable {
            if (!lifetime.beginShutdown()) return null;
            boolean success = false;
            try {
                Object value = invokeService(method, arguments);
                success = true;
                return value;
            } finally {
                lifetime.finishShutdown(success);
                if (success) releaseCatalog.run();
            }
        }

        private Object invokeService(Method method, Object[] arguments) throws Throwable {
            ClassLoader caller = Thread.currentThread().getContextClassLoader();
            try {
                return ConnectorServiceLease.withContext(loader, () -> {
                    try {
                        Object[] unwrapped = arguments == null ? null : arguments.clone();
                        if (unwrapped != null) {
                            for (int index = 0; index < unwrapped.length; index++) {
                                unwrapped[index] = scopedArgument(method, unwrapped[index], caller);
                            }
                        }
                        Object value = method.invoke(delegate, unwrapped);
                        if (method.getName().equals("close") && delegate instanceof ColumnValueReader.RowCursor cursor
                                && !cursor.isDrained()) {
                            throw new InvocationFailure(
                                    new IOException("Connector cursor has no successful drain proof"));
                        }
                        return result(method, value);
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
