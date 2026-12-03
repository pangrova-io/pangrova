package org.pangrova.worker.catalog;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.Objects;
import java.util.ServiceLoader;

/** Explicit bundled private format and borrowed host authority, never the ordinary Worker bootstrap. */
final class PaimonIssuedTaskRuntime {
    private final PaimonCatalogFormat format;
    private final PaimonTaskReadAccess authority;
    private final Path drafts;
    private final long spoolLimit;

    private PaimonIssuedTaskRuntime(PaimonCatalogFormat format, PaimonTaskReadAccess authority,
            Path drafts, long spoolLimit) {
        this.format = Objects.requireNonNull(format);
        this.authority = Objects.requireNonNull(authority);
        this.drafts = Objects.requireNonNull(drafts);
        if (spoolLimit <= 0) throw new IllegalArgumentException("Invalid original Worker spool bound");
        this.spoolLimit = spoolLimit;
    }

    static PaimonIssuedTaskRuntime discover(ClassLoader loader, PaimonTaskReadAccess authority,
            Path drafts, long spoolLimit) {
        var installed = ServiceLoader.load(PaimonCatalogFormat.class, loader).stream().toList();
        if (installed.size() != 1) {
            throw new IllegalStateException("Expected one bundled authoritative Paimon format service");
        }
        return new PaimonIssuedTaskRuntime(installed.get(0).get(), authority, drafts, spoolLimit);
    }

    boolean recognizes(TaskRequest request) { return format.isIssuedWorkerAppend(request); }

    CatalogResourceResolver.CatalogResources resources(TaskRequest request,
            WorkerCatalogRegistry.ResolvedDeclaration selected, ConnectorSession session) {
        var resources = format.workerAppendResources(request, selected.declaration(), selected.resolved(),
                session, authority, drafts, spoolLimit);
        return new CatalogResourceResolver.CatalogResources(resources.pageSinkProvider(), session,
                resources.outputHandle(), resources.columns());
    }
}
