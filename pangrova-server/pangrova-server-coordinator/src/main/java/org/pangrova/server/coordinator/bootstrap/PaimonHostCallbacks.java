package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonAppendAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/** Context of the existing host-owned Paimon ports during a joined call into the format service. */
final class PaimonHostCallbacks {
    private final ConnectorServiceLease.HostContext host = ConnectorServiceLease.captureHostContext();

    Runnable checkpoint(Runnable task) { return host.callback(task); }

    <T> Consumer<T> consumer(Consumer<T> delegate) {
        return value -> host.run(() -> delegate.accept(value));
    }

    <T, R> java.util.function.Function<T, R> function(java.util.function.Function<T, R> delegate) {
        return value -> host.call(() -> delegate.apply(value));
    }

    <T> Iterator<T> iterator(Iterator<T> delegate) {
        return new Iterator<>() {
            @Override public boolean hasNext() { return host.call(delegate::hasNext); }
            @Override public T next() { return host.call(delegate::next); }
            @Override public void remove() { host.run(delegate::remove); }
        };
    }

    PaimonCatalogFormat.Publisher publication(PaimonCatalogFormat.Publisher delegate) {
        return request -> host.call(() -> delegate.publish(request));
    }

    PaimonAppendAuthority append(PaimonAppendAuthority delegate) {
        return new PaimonAppendAuthority(new Parent(delegate.parent()), new Reservations(delegate.reservations()),
                preparations(delegate.preparations()));
    }

    PaimonAppendAuthority.Preparations preparations(PaimonAppendAuthority.Preparations delegate) {
        return new PaimonAppendAuthority.Preparations() {
            @Override public Optional<PaimonCatalogProposal> restore() { return host.call(delegate::restore); }
            @Override public void retain(PaimonCatalogProposal proposal, List<CatalogObjectMembership.Receipt> receipts) {
                host.run(() -> delegate.retain(proposal, receipts));
            }
        };
    }

    private final class Parent implements PaimonAppendAuthority.Parent {
        private final PaimonAppendAuthority.Parent delegate;

        private Parent(PaimonAppendAuthority.Parent delegate) { this.delegate = delegate; }

        @Override public Optional<PaimonAcceptedRequest> load(PaimonStagedObject.Plan plan) {
            return host.call(() -> delegate.load(plan));
        }

        @Override public List<CatalogObjectMembership.Receipt> members(PaimonStagedObject.Plan plan,
                PaimonRetainedPublication accepted) {
            return host.call(() -> delegate.members(plan, accepted));
        }
    }

    private final class Reservations implements PaimonAppendAuthority.Reservations {
        private final PaimonAppendAuthority.Reservations delegate;

        private Reservations(PaimonAppendAuthority.Reservations delegate) { this.delegate = delegate; }

        @Override public void requireUnissuedRows(PaimonStagedObject.Plan plan) {
            host.run(() -> delegate.requireUnissuedRows(plan));
        }

        @Override public List<PaimonAppendAuthority.IssuedObject> adoptOriginalWorkers(PaimonStagedObject.Plan plan) {
            return host.call(() -> delegate.adoptOriginalWorkers(plan));
        }

        @Override public List<PaimonAppendAuthority.IssuedFixedBatch> adoptOriginalFixedWorkers(
                PaimonStagedObject.Plan plan) {
            return host.call(() -> delegate.adoptOriginalFixedWorkers(plan));
        }

        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String sha256) {
            return host.call(() -> delegate.reserve(plan, uri, bytes, sha256));
        }

        @Override public void start(PaimonStagedObject slot) { host.run(() -> delegate.start(slot)); }

        @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
            host.run(() -> delegate.acknowledge(slot, revision));
        }

        @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
            return host.call(() -> delegate.observed(slot));
        }

        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot,
                ExactObjectRevision revision, String digest) {
            return host.call(() -> delegate.confirm(slot, revision, digest));
        }
    }
}
