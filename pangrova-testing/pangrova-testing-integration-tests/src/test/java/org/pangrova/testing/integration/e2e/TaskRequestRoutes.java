package org.pangrova.testing.integration.e2e;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketAddress;
import java.net.URI;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/** Routes a single Worker's task traffic through a test relay without changing its registered identity. */
final class TaskRequestRoutes extends ProxySelector {
    private final AtomicReference<Route> current = new AtomicReference<>();

    AutoCloseable intercept(URI worker, int port) {
        var relay = new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", port));
        var route = new Route(worker, relay);
        if (!current.compareAndSet(null, route)) {
            throw new IllegalStateException("A task transport scenario is already active");
        }
        return () -> current.compareAndSet(route, null);
    }

    @Override
    public List<Proxy> select(URI target) {
        Route route = current.get();
        if (route != null && "http".equals(target.getScheme())
                && route.worker().getRawAuthority().equals(target.getRawAuthority())
                && ("/v1/task".equals(target.getPath()) || target.getPath().startsWith("/v1/task/"))) {
            return List.of(route.relay());
        }
        return List.of(Proxy.NO_PROXY);
    }

    @Override
    public void connectFailed(URI target, SocketAddress address, IOException failure) {
        throw new UncheckedIOException("Task relay connection failed", failure);
    }

    private record Route(URI worker, Proxy relay) {}
}
