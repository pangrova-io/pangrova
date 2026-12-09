package org.pangrova.testing.testkit.security;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/** Scoped JKS selection for a dedicated JVM or a JUnit-isolated test of an unmodified provider. */
public final class TestJvmTrustStore implements AutoCloseable {
    private static final List<String> KEYS = List.of(
            "javax.net.ssl.trustStore", "javax.net.ssl.trustStorePassword", "javax.net.ssl.trustStoreType");
    private final String[] previous = KEYS.stream().map(System::getProperty).toArray(String[]::new);
    private boolean closed;

    private TestJvmTrustStore() {}

    /** Selects exactly the caller's fixture trust store; callers must isolate sibling JVM tests. */
    public static TestJvmTrustStore install(Path store, String password) {
        if (!Files.isRegularFile(store)) throw new IllegalArgumentException("Expected a test trust store file");
        Objects.requireNonNull(password, "password");
        var scope = new TestJvmTrustStore();
        try {
            System.setProperty(KEYS.get(0), store.toAbsolutePath().toString());
            System.setProperty(KEYS.get(1), password);
            System.setProperty(KEYS.get(2), "JKS");
            return scope;
        } catch (RuntimeException | Error failure) {
            scope.close();
            throw failure;
        }
    }

    @Override public void close() {
        if (closed) return;
        for (int i = 0; i < KEYS.size(); i++) {
            if (previous[i] == null) System.clearProperty(KEYS.get(i));
            else System.setProperty(KEYS.get(i), previous[i]);
        }
        closed = true;
    }
}
