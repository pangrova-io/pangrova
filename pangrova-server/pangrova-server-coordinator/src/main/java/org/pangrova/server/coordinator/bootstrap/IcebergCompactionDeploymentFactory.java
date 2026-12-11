package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.query.statement.IcebergWorkerStageOperations;
import org.pangrova.protocol.catalog.IcebergCompactionFinalizationFormat;
import org.pangrova.protocol.catalog.IcebergStageExchange;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Independent retained ordinary Iceberg deployment. No Paimon stage or recovery capability is implied. */
public final class IcebergCompactionDeploymentFactory implements CoordinatorCompactionDeploymentFactory {
    @Override public String providerId() { return "iceberg-static"; }
    @Override public int apiVersion() { return API_VERSION; }

    @Override
    public CoordinatorCompactionDeployment prepare(Map<String, String> properties,
            IndependentPeerCredentialPolicy credentials) {
        var manifest = StaticCompactionTransport.readManifest(properties, Manifest.class);
        var limits = manifest.run().limits();
        var metadata = manifest.metadata().resources();
        metadata.requireWithin(limits.budget());
        var admission = new StaticCompactionAdmission(ConnectorFormat.ICEBERG, limits,
                manifest.catalogs(), manifest.workers());
        // The ordinary reader may reopen the entire produced group. Never issue a partial I/O envelope.
        long requiredReads = Math.addExact(limits.budget().maxInputBytesPerGroup(),
                limits.budget().maxOutputBytesPerGroup());
        if (manifest.workers().stream().anyMatch(peer -> peer.readBytes() < requiredReads)) {
            throw new IllegalArgumentException("Iceberg Worker read budget must also cover the original output");
        }
        var scopes = manifest.catalogs().stream().map(scope -> new IcebergCompactionQualification(
                scope.binding(ConnectorFormat.ICEBERG), scope.tenant(), metadata)).toList();
        var lease = StaticCompactionTransport.millis(manifest.run().leaseTtlMs());
        return new CoordinatorCompactionDeployment(admission::qualify, admission::grant,
                manifest.run().maxActiveRuns(), lease, roles -> {
                    var operations = roles.require(IcebergWorkerStageOperations.class);
                    return StaticCompactionTransport.start(manifest.listener(), manifest.workers(), credentials,
                            List.of(new CompactionStageControlTransport.Endpoint<>(IcebergStageExchange.PATH,
                                    IcebergStageExchange.Call.class, operations::execute)));
                }, Optional.empty(), scopes);
    }

    record Manifest(int version, StaticCompactionTransport.Listener listener, StaticCompactionTransport.Run run,
            Metadata metadata, List<StaticCompactionAdmission.CatalogScope> catalogs,
            List<StaticCompactionAdmission.PeerResources> workers) {
        Manifest {
            java.util.Objects.requireNonNull(listener);
            java.util.Objects.requireNonNull(run);
            java.util.Objects.requireNonNull(metadata);
            catalogs = List.copyOf(catalogs);
            workers = List.copyOf(workers);
            if (version != 1 || catalogs.size() > StaticCompactionTransport.MAX_PEERS
                    || workers.size() > StaticCompactionTransport.MAX_PEERS) {
                throw new IllegalArgumentException("Invalid Iceberg manifest version or deployment bound");
            }
        }
    }

    record Metadata(String directory, long fileBytes, long spoolBytes, int windowBytes, int readStreams) {
        IcebergCompactionFinalizationFormat.MetadataResources resources() {
            var path = Path.of(directory);
            if (!path.isAbsolute() || !Files.isDirectory(path)) {
                throw new IllegalArgumentException("Iceberg metadata requires a provisioned local spool directory");
            }
            return new IcebergCompactionFinalizationFormat.MetadataResources(
                    path, fileBytes, spoolBytes, windowBytes, readStreams);
        }
    }
}
