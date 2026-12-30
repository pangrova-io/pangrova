package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.index.FileSystemAccessor;
import java.util.Optional;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.build.IndexBuildMetrics;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.indexing.strategy.IndexEngineRegistry;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

/** Physical scalar writer only. Claims, source holds, outputs and publications all belong to Meta. */
record MetaScalarBuildService(
        IndexBuildCoordinator builder, String root, Optional<FileSystemAccessor> output, Optional<MetaIndexSnapshotPeer> referencePeer)
        implements AutoCloseable {
    static MetaScalarBuildService open(CoordinatorBootstrapConfig host, CatalogRegistry handles,
            MetaCatalogDeploymentProjection projection, MetricsProvider metrics) {
        if (!host.indexingEnabled() || !host.role().isMaintenance()) {
            throw new IllegalStateException("Scalar construction requires a configured maintenance role");
        }
        handles.requireDeploymentOwner(projection);
        String root = host.baseIndexPath();
        var config = host.indexingConfig() == null ? new IndexingConfig(root, true, null, null) : host.indexingConfig();
        if (!root.equals(config.baseIndexPath())) throw new IllegalStateException("Conflicting scalar output roots");
        var engines = new IndexEngineRegistry(MetaScalarBuildService.class.getClassLoader());
        if (engines.size() == 0) throw new IllegalStateException("Missing JVM scalar index strategy");
        var serde = new IndexSerializer(TypeSerializerRegistry.fromStrategies(engines.providers()), config.checksumEnabled());
        var resources = new IndexBuildContext(config, engines, new IndexStorageManager(), serde);
        var configured = MetaIcebergOriginals.decoder();
        var output = configured instanceof org.pangrova.connector.api.index.LocalScalarOutput local
                ? local.createOnlyLocal(root) : Optional.<FileSystemAccessor>empty();
        var peer=host.transport().fileCustodyPeerRoster().map(OrdinaryFileDeployment::readRoster).map(OrdinaryFileDeployment.Roster::indexReferencePeer)
                .map(uri->new MetaIndexSnapshotPeer(uri,host.shuffleTlsConfig(),host.internalAuthSecret()));
        return new MetaScalarBuildService(
                new IndexBuildCoordinator(
                        resources, metrics == null ? null : new IndexBuildMetrics(metrics)),
                root,
                output,peer);
    }

    @Override
    public void close() {
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null, builder::close,
                () -> {
                    if (output.isPresent()) {
                        try { output.orElseThrow().close(); }
                        catch (Exception failure) { throw new IllegalStateException("Cannot close original scalar output", failure); }
                    }
                });
    }
}
