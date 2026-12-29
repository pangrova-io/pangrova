package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.UUID;

/** Borrowed original V192 owner. Every call re-enters its existing host context, not the plugin loader. */
record IcebergInitialSlotFixture(ConnectorServiceLease.HostContext host,
        CatalogWriteObjectReservation.Authority original) implements CatalogWriteObjectReservation.Authority {
    @Override public CatalogWriteObjectReservation.Plan plan() { return host.call(original::plan); }
    @Override public List<CatalogWriteObjectReservation.Recorded> recoverPage(UUID after, int maximum)
            throws IOException {
        return call(() -> original.recoverPage(after, maximum));
    }
    @Override public CatalogWriteObjectReservation reserve(String uri, long bytes, String sha256) throws IOException {
        return call(() -> original.reserve(uri, bytes, sha256));
    }
    @Override public void start(CatalogWriteObjectReservation slot) throws IOException {
        call(() -> {
            original.start(slot);
            return null;
        });
    }
    @Override public void acknowledge(CatalogWriteObjectReservation slot, ExactObjectRevision exact) throws IOException {
        call(() -> {
            original.acknowledge(slot, exact);
            return null;
        });
    }
    @Override public ExactObjectRevision acknowledged(CatalogWriteObjectReservation slot) throws IOException {
        return call(() -> original.acknowledged(slot));
    }
    @Override public CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation slot,
            ExactObjectRevision exact, String digest) throws IOException {
        return call(() -> original.confirm(slot, exact, digest));
    }

    private <T> T call(Work<T> work) throws IOException {
        try {
            return host.call(() -> {
                try {
                    return work.run();
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }
    @FunctionalInterface
    private interface Work<T> {
        T run() throws IOException;
    }
}
