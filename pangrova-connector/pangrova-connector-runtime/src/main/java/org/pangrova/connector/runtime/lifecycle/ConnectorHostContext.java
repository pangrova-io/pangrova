package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.runtime.enums.SharedPackagePolicy;
import org.pangrova.connector.runtime.lifecycle.exception.InvocationFailure;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/** Borrowed host ports remain host-owned inside an independently loaded connector catalog. */
final class ConnectorHostContext implements ConnectorContext {
    private final ConnectorContext context;
    private final ConnectorServiceLease.HostContext host;
    private final ClassLoader owner;
    private final Map<Object, ManagedSourceCatalog> sources = new IdentityHashMap<>();
    private final Map<Object, ManagedTableCatalogAuthority> tableCatalogs = new IdentityHashMap<>();
    private final Map<Object, NativeDatasetControlPlane> nativePorts = new IdentityHashMap<>();
    private final Map<Object, ExternalSourceRegistrationService> externalRegistrations = new IdentityHashMap<>();

    private ConnectorHostContext(ConnectorContext context, ClassLoader owner) {
        this.context = context;
        this.owner = owner;
        host = ConnectorServiceLease.captureHostContext();
    }

    static ConnectorContext capture(ConnectorContext context, ClassLoader owner) {
        if (context == null) return null;
        var scoped = new ConnectorHostContext(context, owner);
        return (ConnectorContext) scoped.port(ConnectorContext.class, context, true);
    }

    @Override
    public Optional<ManagedSourceCatalog> managedSourceCatalog() {
        return host.call(context::managedSourceCatalog)
                .map(source -> rootPort(ManagedSourceCatalog.class, source, sources));
    }

    @Override
    public Optional<ManagedTableCatalogAuthority> managedTableCatalogAuthority() {
        return host.call(context::managedTableCatalogAuthority)
                .map(port -> rootPort(ManagedTableCatalogAuthority.class, port, tableCatalogs));
    }

    @Override
    public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() {
        return host.call(context::nativeDatasetControlPlane)
                .map(port -> rootPort(NativeDatasetControlPlane.class, port, nativePorts));
    }

    @Override
    public Optional<ExternalSourceRegistrationService> externalSourceRegistration() {
        return host.call(context::externalSourceRegistration)
                .map(port -> rootPort(ExternalSourceRegistrationService.class, port, externalRegistrations));
    }

    /** Cache only original initialization ports, not per-operation nested resources. */
    private synchronized <T> T rootPort(Class<T> contract, T delegate, Map<Object, T> proxies) {
        return proxies.computeIfAbsent(delegate, key -> contract.cast(port(contract, delegate, true)));
    }

    private Object port(Class<?> contract, Object delegate, boolean onHost) {
        Set<Class<?>> interfaces = new LinkedHashSet<>();
        interfaces.add(contract);
        collectSharedInterfaces(delegate.getClass(), interfaces);
        if (contract == ConnectorContext.class) {
            // Preserve only explicit SPI extensions of this context, never unrelated host ports.
            interfaces.removeIf(type -> type != contract
                    && (!contract.isAssignableFrom(type) || !executablePort(type)));
            if (interfaces.size() == 1) return this;
        }
        return Proxy.newProxyInstance(contract.getClassLoader(), interfaces.toArray(Class<?>[]::new),
                (proxy, method, arguments) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        if (method.getName().equals("equals")) return proxy == arguments[0];
                        if (method.getName().equals("hashCode")) return System.identityHashCode(proxy);
                    }
                    try {
                        if (contract == ConnectorContext.class && method.getDeclaringClass() == contract) {
                            return invoke(this, method, arguments);
                        }
                        if (onHost) {
                            Object[] scoped = callbacks(method, arguments);
                            Object value = host.call(() -> invoke(delegate, method, scoped));
                            return nestedPort(method, value);
                        }
                        return ConnectorServiceLease.withContext(owner, () -> invoke(delegate, method, arguments));
                    } catch (InvocationFailure failure) {
                        throw failure.getCause();
                    }
                });
    }

    /** Preserve actual optional SPI capabilities already shared by the loader, never implementation interfaces. */
    private static void collectSharedInterfaces(Class<?> type, Set<Class<?>> interfaces) {
        if (type == null) return;
        for (Class<?> candidate : type.getInterfaces()) {
            if (candidate.isInterface() && Modifier.isPublic(candidate.getModifiers()) && !candidate.isSealed()
                    && SharedPackagePolicy.isSpiType(candidate.getName())) {
                interfaces.add(candidate);
            }
            collectSharedInterfaces(candidate, interfaces);
        }
        collectSharedInterfaces(type.getSuperclass(), interfaces);
    }

    /** The existing explicitly shared signature dependencies include the nested executable host ports. */
    private static boolean executablePort(Class<?> type) {
        return type.isInterface() && !type.isSealed() && Modifier.isPublic(type.getModifiers())
                && SharedPackagePolicy.isExplicitSpiType(type.getName());
    }

    private Object nestedPort(Method method, Object value) {
        if (value == null) return null;
        Class<?> type = method.getReturnType();
        if (executablePort(type)) return port(type, value, true);
        if (type == Optional.class && method.getGenericReturnType() instanceof ParameterizedType generic
                && generic.getActualTypeArguments()[0] instanceof Class<?> optional && executablePort(optional)) {
            return ((Optional<?>) value).map(nested -> port(optional, nested, true));
        }
        return value;
    }

    /** Restore only declared synchronous source callbacks and actual private executable signature dependencies. */
    private Object[] callbacks(Method method, Object[] arguments) {
        if (arguments == null) return null;
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        Object[] scoped = arguments.clone();
        Class<?>[] types = method.getParameterTypes();
        for (int index = 0; index < scoped.length; index++) {
            if (method.getDeclaringClass() == ManagedSourceCatalog.class && types[index] == Supplier.class
                    && scoped[index] instanceof Supplier<?> supplier) {
                scoped[index] = (Supplier<?>) () -> ConnectorServiceLease.withContext(caller, supplier);
            } else if (method.getDeclaringClass() == ManagedSourceCatalog.class && types[index] == Function.class
                    && scoped[index] instanceof Function<?, ?> function) {
                scoped[index] = callback(function, caller);
            } else if (scoped[index] != null && executablePort(types[index])
                    && scoped[index].getClass().getClassLoader() == owner) {
                scoped[index] = port(types[index], scoped[index], false);
            }
        }
        return scoped;
    }

    private static <T, R> Function<T, R> callback(Function<T, R> delegate, ClassLoader caller) {
        return value -> ConnectorServiceLease.withContext(caller, () -> delegate.apply(value));
    }

    private static Object invoke(Object delegate, Method method, Object[] arguments) {
        try {
            return method.invoke(delegate, arguments);
        } catch (InvocationTargetException failure) {
            throw new InvocationFailure(failure.getCause());
        } catch (IllegalAccessException failure) {
            throw new IllegalStateException("Cannot invoke the shared host connector port " + method, failure);
        }
    }
}
