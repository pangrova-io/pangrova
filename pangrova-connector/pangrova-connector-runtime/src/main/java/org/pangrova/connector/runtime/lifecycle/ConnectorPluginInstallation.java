package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.connector.runtime.classloader.PluginClassLoader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;
import java.util.function.Supplier;

/** Owns one installed loader and all its admitted catalog instances. */
final class ConnectorPluginInstallation {
    private final PluginClassLoader loader;
    private int factoriesInUse;
    private int catalogs;
    private int services;
    private boolean accepting = true;

    ConnectorPluginInstallation(PluginClassLoader loader) {
        this.loader = Objects.requireNonNull(loader);
    }

    PluginClassLoader loader() {
        return loader;
    }

    <T> T invoke(Supplier<T> action) {
        synchronized (this) {
            if (!accepting) throw new IllegalStateException("Connector plugin installation is closing or closed");
            factoriesInUse++;
        }
        try {
            return loader.withContext(action);
        } finally {
            synchronized (this) {
                factoriesInUse--;
            }
        }
    }

    synchronized void retainCatalog() {
        catalogs++;
    }

    synchronized void releaseCatalog() {
        catalogs--;
    }

    synchronized void retainService() { services++; }

    synchronized void releaseService() { services--; }

    synchronized void close() {
        accepting = false;
        if (factoriesInUse != 0 || catalogs != 0 || services != 0) {
            throw new IllegalStateException("Connector plugin " + loader.getPluginName()
                    + " has undrained factories or catalogs: "
                    + factoriesInUse + " factory calls, " + catalogs + " catalogs, " + services + " services");
        }
        try {
            loader.close();
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed closing connector plugin " + loader.getPluginName(), failure);
        }
    }
}
