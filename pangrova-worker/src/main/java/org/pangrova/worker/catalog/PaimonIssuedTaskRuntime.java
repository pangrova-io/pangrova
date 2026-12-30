package org.pangrova.worker.catalog;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.protocol.catalog.PaimonWriteTaskContract;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/** Explicit bundled private format and borrowed host authority, never the ordinary Worker bootstrap. */
final class PaimonIssuedTaskRuntime implements AutoCloseable {
    private final ConnectorServiceLease<PaimonCatalogFormat> format;
    private final PaimonTaskReadAccess authority;
    private final Path drafts;
    private final long spoolLimit;

    private PaimonIssuedTaskRuntime(ConnectorServiceLease<PaimonCatalogFormat> format, PaimonTaskReadAccess authority,
            Path drafts, long spoolLimit) {
        this.format = Objects.requireNonNull(format);
        this.authority = new HostReadAccess(Objects.requireNonNull(authority),
                ConnectorServiceLease.captureHostContext());
        this.drafts = Objects.requireNonNull(drafts);
        if (spoolLimit <= 0) throw new IllegalArgumentException("Invalid original Worker spool bound");
        this.spoolLimit = spoolLimit;
    }

    static PaimonIssuedTaskRuntime discover(ConnectorPluginInventory plugins, PaimonTaskReadAccess authority,
            Path drafts, long spoolLimit) {
        var format = plugins.acquireBundledService(ConnectorFormat.PAIMON.connectorId(),
                PaimonCatalogFormat.class).orElseThrow(
                    () -> new IllegalStateException("Expected one bundled authoritative Paimon format service"));
        return open(format, authority, drafts, spoolLimit);
    }

    static PaimonIssuedTaskRuntime qualifyScoped(ConnectorPluginInventory plugins, ClassLoader host,
            PaimonTaskReadAccess authority, Path drafts, long spoolLimit) {
        var format = plugins.acquireService(ConnectorFormat.PAIMON.connectorId(),
                PaimonCatalogFormat.class).orElseThrow(
                    () -> new IllegalStateException("Expected one installed authoritative Paimon format service"));
        try {
            if (format.call(service -> service.getClass().getClassLoader()) == host) {
                throw new IllegalStateException("Scoped qualification requires the installed private Paimon service");
            }
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, format);
            throw failure;
        }
        return open(format, authority, drafts, spoolLimit);
    }

    private static PaimonIssuedTaskRuntime open(ConnectorServiceLease<PaimonCatalogFormat> format,
            PaimonTaskReadAccess authority, Path drafts, long spoolLimit) {
        try {
            return new PaimonIssuedTaskRuntime(format, authority, drafts, spoolLimit);
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, format);
            throw failure;
        }
    }

    boolean recognizes(TaskRequest request) { return format.call(service -> service.isIssuedWorkerAppend(request)); }

    /** Verify the signed Meta parent and original assigned Worker before resolving role-local credentials. */
    void requirePrivateOriginal(TaskRequest task, org.pangrova.connector.api.metadata.SourceCatalogDeclaration source,
            PaimonWriteTaskContract.Target target) {
        format.call(service -> {
            var admission = service.reopenWorkerAdmission(task, source);
            target.requireOriginal(task, admission);
            admission.requireOriginal(authority);
            return null;
        });
    }

    CatalogResourceResolver.CatalogResources resources(TaskRequest request,
            WorkerCatalogRegistry.ResolvedDeclaration selected, ConnectorSession session,
            PaimonWriteTaskContract.Target target) {
        return format.call(service -> {
            if (target != null) {
                target.requireOriginal(request, service.reopenWorkerAdmission(request, selected.declaration()));
            }
            var resources = service.workerAppendResources(request, selected.declaration(), selected.resolved(),
                    session, authority, drafts, spoolLimit);
            return new CatalogResourceResolver.CatalogResources(
                    format.scopePageSinkProvider(resources.pageSinkProvider()), session,
                    resources.outputHandle(), resources.columns());
        });
    }

    @Override public void close() { format.close(); }

    /** The original host authority is borrowed, including when the SDK calls it from a deferred sink. */
    private record HostReadAccess(PaimonTaskReadAccess delegate, ConnectorServiceLease.HostContext context)
            implements PaimonTaskReadAccess {
        @Override public void requireOriginal(OriginalSdkWriteAdmission.Paimon admission) {
            context.run(() -> delegate.requireOriginal(admission));
        }

        @Override public void requireOriginal(OriginalSdkWriteAdmission.PaimonFixed admission) {
            context.run(() -> delegate.requireOriginal(admission));
        }

        @Override public PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.Paimon admission) {
            return context.call(() -> delegate.taskParent(admission));
        }

        @Override public PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.PaimonFixed admission) {
            return context.call(() -> delegate.taskParent(admission));
        }

        @Override public List<CatalogObjectMembership.Receipt> taskMembers(
                OriginalSdkWriteAdmission.Paimon admission, long start, int limit) {
            return context.call(() -> delegate.taskMembers(admission, start, limit));
        }

        @Override public List<CatalogObjectMembership.Receipt> taskMembers(
                OriginalSdkWriteAdmission.PaimonFixed admission, long start, int limit) {
            return context.call(() -> delegate.taskMembers(admission, start, limit));
        }
    }
}
