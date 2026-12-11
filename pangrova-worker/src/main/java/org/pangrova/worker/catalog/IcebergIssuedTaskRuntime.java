package org.pangrova.worker.catalog;

import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat;
import org.pangrova.protocol.catalog.IcebergTaskReadAccess;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.Objects;

/** Explicit private plugin service and the borrowed original registered task metadata owner. */
final class IcebergIssuedTaskRuntime implements AutoCloseable {
    private final ConnectorServiceLease<IcebergOriginalSdkWriteFormat> format;
    private final IcebergTaskReadAccess authority;
    private final Path drafts;
    private final long spoolLimit;

    private IcebergIssuedTaskRuntime(ConnectorServiceLease<IcebergOriginalSdkWriteFormat> format,
            IcebergTaskReadAccess authority, Path drafts, long spoolLimit) {
        this.format = Objects.requireNonNull(format);
        var host = ConnectorServiceLease.captureHostContext();
        this.authority = original -> host.call(() -> authority.originalParent(original));
        this.drafts = Objects.requireNonNull(drafts);
        if (spoolLimit <= 0) throw new IllegalArgumentException("Expected original Iceberg spool bound");
        this.spoolLimit = spoolLimit;
    }

    static IcebergIssuedTaskRuntime qualifyScoped(ConnectorPluginInventory plugins, ClassLoader host,
            IcebergTaskReadAccess authority, Path drafts, long spoolLimit) {
        var format = plugins.acquireService("iceberg", IcebergOriginalSdkWriteFormat.class).orElseThrow(
                () -> new IllegalStateException("Expected one private original Iceberg SDK write service"));
        try {
            if (format.call(service -> service.getClass().getClassLoader()) == host) {
                throw new IllegalStateException("Scoped original Iceberg requires its installed private provider");
            }
            return new IcebergIssuedTaskRuntime(format, Objects.requireNonNull(authority), drafts, spoolLimit);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, format);
            throw failure;
        }
    }

    boolean recognizes(TaskRequest request) { return format.call(service -> service.recognizes(request)); }

    CatalogResourceResolver.CatalogResources resources(TaskRequest request,
            WorkerCatalogRegistry.ResolvedDeclaration selected, ConnectorSession session) {
        return format.call(service -> {
            var resources = service.workerResources(request, selected.declaration(), selected.resolved(),
                    session, authority, drafts, spoolLimit);
            return new CatalogResourceResolver.CatalogResources(
                    format.scopePageSinkProvider(resources.pageSinkProvider()), session,
                    resources.handle(), resources.columns());
        });
    }

    @Override public void close() { format.close(); }
}
