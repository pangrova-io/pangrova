package org.pangrova.worker.catalog;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat;
import org.pangrova.protocol.catalog.IcebergTaskReadAccess;
import org.pangrova.protocol.catalog.IcebergCdcReadParent;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.Objects;

/** Explicit private plugin service and the borrowed original registered task metadata owner. */
final class IcebergIssuedTaskRuntime implements AutoCloseable {
    private final ConnectorServiceLease<IcebergOriginalSdkWriteFormat> format;
    private final IcebergTaskReadAccess authority;
    private final Path drafts;
    private final long spoolLimit;
    private final boolean cdcQualified;

    private IcebergIssuedTaskRuntime(ConnectorServiceLease<IcebergOriginalSdkWriteFormat> format,
            IcebergTaskReadAccess authority, Path drafts, long spoolLimit, boolean cdcQualified) {
        this.cdcQualified = cdcQualified;
        this.format = Objects.requireNonNull(format);
        var host = ConnectorServiceLease.captureHostContext();
        this.authority = new IcebergTaskReadAccess() {
            @Override public IcebergOriginalWriteParent originalParent(OriginalSdkWriteAdmission.Iceberg original) {
                return host.call(() -> authority.originalParent(original));
            }
            @Override public IcebergCdcReadParent cdcParent(OriginalSdkWriteAdmission.IcebergCdc original) {
                return host.call(() -> authority.cdcParent(original));
            }
            @Override public IcebergCdcReadParent.Page cdcMembers(OriginalSdkWriteAdmission.IcebergCdc original,
                    String digest, int start, int limit) {
                return host.call(() -> authority.cdcMembers(original, digest, start, limit));
            }
        };
        this.drafts = Objects.requireNonNull(drafts);
        if (spoolLimit <= 0) throw new IllegalArgumentException("Expected original Iceberg spool bound");
        this.spoolLimit = spoolLimit;
    }

    static IcebergIssuedTaskRuntime qualifyScoped(ConnectorPluginInventory plugins, ClassLoader host,
            IcebergTaskReadAccess authority, Path drafts, long spoolLimit) {
        return qualifyScoped(plugins, host, authority, drafts, spoolLimit, false);
    }

    static IcebergIssuedTaskRuntime qualifyScoped(ConnectorPluginInventory plugins, ClassLoader host,
            IcebergTaskReadAccess authority, Path drafts, long spoolLimit, boolean cdcQualified) {
        var format = plugins.acquireService(ConnectorFormat.ICEBERG.connectorId(),
                IcebergOriginalSdkWriteFormat.class).orElseThrow(
                    () -> new IllegalStateException("Expected one private original Iceberg SDK write service"));
        try {
            if (format.call(service -> service.getClass().getClassLoader()) == host) {
                throw new IllegalStateException("Scoped original Iceberg requires its installed private provider");
            }
            return new IcebergIssuedTaskRuntime(
                    format, Objects.requireNonNull(authority), drafts, spoolLimit, cdcQualified);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, format);
            throw failure;
        }
    }

    java.util.Optional<org.pangrova.protocol.catalog.IcebergIdentityAppendRoster>
            managedIdentityAppend(TaskRequest original) {
        return format.call(sdk -> sdk.managedIdentityAppend(original));
    }

    void requireManagedParent(org.pangrova.protocol.catalog.IcebergIssuedWrite allocation,
            org.pangrova.protocol.catalog.IcebergWriteTaskContract.Head selected) {
        var original = authority.originalParent(new OriginalSdkWriteAdmission.Iceberg(allocation));
        original.requireAllocation(allocation);
        var metadata = original.metadata();
        if (!selected.metadataLocation().equals(metadata.uri()) || !selected.metadata().equals(metadata.revision())
                || !selected.metadataSha256().equals(metadata.sha256())) {
            throw new SecurityException("Private Iceberg parent differs from the approved Meta selection");
        }
    }

    boolean recognizes(TaskRequest request) {
        return format.call(service -> service.recognizes(request) || cdcQualified && service.recognizesCdc(request));
    }

    CatalogResourceResolver.CatalogResources resources(TaskRequest request,
            WorkerCatalogRegistry.ResolvedDeclaration selected, ConnectorSession session) {
        return format.call(service -> {
            if (request.getTaskKind() == TaskKind.TASK_KIND_CDC_INGEST && !cdcQualified) {
                throw new IllegalStateException("Original Iceberg CDC Worker role is not qualified");
            }
            var resources = request.getTaskKind() == TaskKind.TASK_KIND_CDC_INGEST
                    ? service.cdcWorkerResources(request, selected.declaration(), selected.resolved(),
                            session, authority, drafts, spoolLimit)
                    : service.workerResources(request, selected.declaration(), selected.resolved(),
                            session, authority, drafts, spoolLimit);
            return new CatalogResourceResolver.CatalogResources(
                    format.scopePageSinkProvider(resources.pageSinkProvider()), session,
                    resources.handle(), resources.columns());
        });
    }

    @Override public void close() { format.close(); }
}
