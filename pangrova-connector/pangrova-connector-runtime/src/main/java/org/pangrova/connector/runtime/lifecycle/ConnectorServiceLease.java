package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.runtime.classloader.PluginClassLoader;

import java.util.Objects;
import java.util.HexFormat;
import java.util.HashSet;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.util.function.Function;
import java.util.function.Supplier;

/** Keeps one artifact-owned plugin service available, including deferred execution and joined resource close. */
@Internal
public final class ConnectorServiceLease<S> implements AutoCloseable {
    private final Class<S> contract;
    private final S service;
    private final ClassLoader owner;
    private final Runnable release;
    private ConnectorInvocationScope scope;
    private int calls;
    private boolean closing;
    private boolean draining;
    private boolean released;

    ConnectorServiceLease(Class<S> contract, S service, ClassLoader owner, Runnable release) {
        this.contract = Objects.requireNonNull(contract);
        this.service = Objects.requireNonNull(service);
        this.owner = Objects.requireNonNull(owner);
        this.release = Objects.requireNonNull(release);
    }

    /** Exact provider artifact and private loader's ordered SDK dependency closure. */
    public record ArtifactIdentity(String serviceArtifactSha256, String loaderClosureSha256) {}

    /**
     * Measure the admitted isolated service's actual artifact and its private classpath.
     * Loose classes and bundled roles without an independently pinned private closure are unavailable.
     */
    public ArtifactIdentity requireIsolatedArtifactIdentity() {
        return call(instance -> {
            if (!(owner instanceof PluginClassLoader plugin)) {
                throw new IllegalStateException("Connector service requires its isolated release artifact closure");
            }
            var code = instance.getClass().getProtectionDomain().getCodeSource();
            if (code == null || code.getLocation() == null) {
                throw new IllegalStateException("Connector service has no verifiable release artifact");
            }
            Path serviceArtifact = artifact(code.getLocation());
            String serviceSha = null;
            var closure = Sha256Digests.sha256();
            Sha256Digests.updateUtf8Frame(closure, "pangrova-connector-role-artifact-closure-v1");
            var names = new HashSet<String>();
            for (URL url : plugin.getURLs()) {
                Path file = artifact(url);
                String name = file.getFileName().toString();
                if (!names.add(name)) {
                    throw new IllegalStateException("Connector release contains duplicate artifact names");
                }
                String digest = artifactDigest(file);
                Sha256Digests.updateUtf8Frame(closure, name);
                Sha256Digests.updateUtf8Frame(closure, digest);
                if (file.equals(serviceArtifact)) serviceSha = digest;
            }
            if (serviceSha == null) {
                throw new IllegalStateException("Connector service artifact is outside its actual isolated classpath");
            }
            return new ArtifactIdentity(serviceSha, HexFormat.of().formatHex(closure.digest()));
        });
    }

    private static Path artifact(URL location) {
        if (!"file".equals(location.getProtocol())) {
            throw new IllegalStateException("Connector service has no verifiable local artifact");
        }
        try {
            var path = Path.of(location.toURI()).toAbsolutePath().normalize();
            if (!Files.isRegularFile(path)) {
                throw new IllegalStateException("Connector service is not loaded from a file artifact");
            }
            return path;
        } catch (URISyntaxException invalid) {
            throw new IllegalStateException("Connector service artifact location is invalid", invalid);
        }
    }

    private static String artifactDigest(Path path) {
        var digest = Sha256Digests.sha256();
        try (var input = new DigestInputStream(Files.newInputStream(path), digest)) {
            if (input.transferTo(OutputStream.nullOutputStream()) == 0) {
                throw new IOException("Connector service artifact is empty");
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (IOException failed) {
            throw new UncheckedIOException("Cannot measure the original connector service artifact", failed);
        }
    }

    /** All plugin entry points, including the close of objects obtained from the service, use this owner scope. */
    public <T> T call(Function<? super S, T> callback) {
        Objects.requireNonNull(callback);
        synchronized (this) {
            if (closing) throw new IllegalStateException("Connector service lease is closing");
            calls++;
        }
        try {
            return withContext(owner, () -> callback.apply(service));
        } finally {
            synchronized (this) {
                calls--;
            }
        }
    }

    /**
     * Preserve the shared PageSink SPI and its real capabilities when the format service
     * returns a provider. Nested sinks remain owned by the lease until physically closed.
     */
    public synchronized ConnectorPageSinkProvider scopePageSinkProvider(ConnectorPageSinkProvider provider) {
        return invocationScope().pageSinkProvider(provider);
    }

    /** Exposes exactly the shared service selected by the host inventory, retaining its invocation lifetime. */
    public synchronized S scopedService() {
        return invocationScope().scopedService(contract, service);
    }

    private ConnectorInvocationScope invocationScope() {
        if (closing) throw new IllegalStateException("Connector service lease is closing");
        if (scope == null) scope = new ConnectorInvocationScope(owner, () -> {}, contract);
        return scope;
    }

    static <T> T withContext(ClassLoader owner, Supplier<T> operation) {
        var thread = Thread.currentThread();
        var prior = thread.getContextClassLoader();
        thread.setContextClassLoader(owner);
        try {
            return operation.get();
        } finally {
            thread.setContextClassLoader(prior);
        }
    }

    /** Capture the host context before a plugin invokes this host-owned checkpoint. */
    public static Runnable hostCallback(Runnable callback) {
        Objects.requireNonNull(callback);
        return captureHostContext().callback(callback);
    }

    /** Captures the trusted host's context for typed, deferred authority callbacks. */
    public static HostContext captureHostContext() {
        return new HostContext(Thread.currentThread().getContextClassLoader());
    }

    public static final class HostContext {
        private final ClassLoader loader;

        private HostContext(ClassLoader loader) { this.loader = loader; }

        public <T> T call(Supplier<T> callback) {
            return withContext(loader, Objects.requireNonNull(callback));
        }

        public Runnable callback(Runnable callback) {
            Objects.requireNonNull(callback);
            return () -> run(callback);
        }

        /** Invokes the host-owned operation with its captured context. */
        public void run(Runnable callback) {
            Objects.requireNonNull(callback);
            call(() -> {
                callback.run();
                return null;
            });
        }
    }

    /** Closes the physical resource under its original context; a failed drain remains retryable. */
    public void closeAfter(Runnable drain) {
        Objects.requireNonNull(drain);
        synchronized (this) {
            if (released) return;
            closing = true;
            if (calls != 0 || draining) throw new IllegalStateException("Connector service still has active calls");
            draining = true;
        }
        // Never hold the ownership monitor while plugin code joins physical IO or calls back into the host.
        try {
            if (scope != null) scope.closeServiceScope();
            withContext(owner, () -> {
                drain.run();
                return null;
            });
            release.run();
            synchronized (this) {
                released = true;
            }
        } finally {
            synchronized (this) {
                draining = false;
            }
        }
    }

    @Override public void close() { closeAfter(() -> {}); }
}
