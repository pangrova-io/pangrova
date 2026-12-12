package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.write.PaimonPageSinkProvider;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.HealthCheckResult;
import org.pangrova.connector.api.metadata.IncrementalScanCapability;
import org.pangrova.connector.api.metadata.ConnectorOutputHandleCodec;
import org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec;
import org.apache.paimon.catalog.Catalog;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Paimon connector providing metadata, split management, and page source access.
 * Wraps a real Paimon Catalog instance for all operations.
 */
public class PaimonConnector implements Connector {

    private final String catalogName;
    private final Catalog catalog;
    private final PaimonMetadata metadata;
    private final PaimonSplitManager splitManager;
    private final PaimonPageSourceProvider pageSourceProvider;
    private final PaimonPageSinkProvider pageSinkProvider;
    private final PaimonMaterializationSourceProvider materializationSourceProvider;
    private final PaimonSplitRegistry splitRegistry;
    private final AtomicBoolean shutdownInProgress = new AtomicBoolean();
    private volatile boolean catalogClosed;

    PaimonConnector(String catalogName, Catalog catalog, String tempDir) {
        this(catalogName, catalog, tempDir, Optional.empty());
    }

    PaimonConnector(String catalogName, Catalog catalog, String tempDir,
            Optional<ExternalSourceRegistrationService> externalRegistration) {
        this.catalogName = catalogName;
        this.catalog = catalog;
        this.splitRegistry = new PaimonSplitRegistry();
        this.metadata = new PaimonMetadata(catalog, catalogName, splitRegistry, tempDir, externalRegistration);
        this.splitManager = new PaimonSplitManager(catalogName, catalog, splitRegistry);
        this.pageSourceProvider = new PaimonPageSourceProvider(splitRegistry);
        this.pageSinkProvider = new PaimonPageSinkProvider(catalog, tempDir);
        this.materializationSourceProvider = new PaimonMaterializationSourceProvider(catalogName, catalog);
    }

    @Override
    public ConnectorMetadata getMetadata(ConnectorSession session) {
        return metadata;
    }

    @Override
    public Optional<org.pangrova.connector.api.materialization.SourceProvider> getMaterializationSourceProvider() {
        return Optional.of(materializationSourceProvider);
    }

    /** Immutable lifecycle counters only; this observation never issues an SDK read or admission authority. */
    public record LifecycleDiagnostics(int pendingSplitRegistrations, int activeReaders) { }

    /** Samples both counters under the actual registry's ownership lock. */
    public LifecycleDiagnostics lifecycleDiagnostics() {
        return splitRegistry.lifecycleDiagnostics();
    }

    @Override
    public void registerCommitListener(org.pangrova.connector.api.index.CommitListener listener) {
        metadata.registerCommitListener(listener);
    }

    @Override
    public ConnectorSplitManager getSplitManager() {
        return splitManager;
    }

    @Override
    public ConnectorPageSourceProvider getPageSourceProvider() {
        return pageSourceProvider;
    }

    @Override
    public ConnectorPageSinkProvider getPageSinkProvider() {
        return pageSinkProvider;
    }

    @Override
    public ConnectorOutputHandleCodec getOutputHandleCodec() {
        return new PaimonOutputHandleCodec();
    }

    @Override
    public Optional<org.pangrova.connector.api.metadata.NativePhysicalWriteProvider> getNativePhysicalWriteProvider() {
        return Optional.of(metadata.physicalWriteProvider());
    }

    @Override
    public Optional<IncrementalScanCapability> getIncrementalScanCapability() {
        return Optional.of(new PaimonIncrementalScanCapability(catalog));
    }

    @Override
    public HealthCheckResult healthCheck() {
        return HealthCheckResult.healthy();
    }

    @Override
    public void shutdown() {
        if (!shutdownInProgress.compareAndSet(false, true)) {
            throw new IllegalStateException("Paimon connector shutdown is still in progress");
        }
        try {
            if (catalogClosed) return;
            splitRegistry.close();
            catalog.close();
            catalogClosed = true;
        } catch (Exception failure) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_TRANSIENT_ERROR,
                    "Paimon connector shutdown failed: " + catalogName, failure);
        } finally {
            shutdownInProgress.set(false);
        }
    }

    public String getCatalogName() {
        return catalogName;
    }
}
