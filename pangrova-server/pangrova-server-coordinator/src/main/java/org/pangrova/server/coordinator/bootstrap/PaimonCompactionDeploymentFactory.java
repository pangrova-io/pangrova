package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.query.statement.PaimonWorkerStageOperations;
import org.pangrova.protocol.catalog.PaimonStageMessages;
import org.pangrova.protocol.catalog.PaimonStageExchange;

import java.util.List;
import java.util.Map;

/**
 * Explicit static Paimon deployment provider. Catalog/tenant and Worker incarnations must already
 * be provisioned by the deployment owner. A changed incarnation needs a new deployment manifest;
 * this provider never promotes a newly observed Worker or fabricates its credentials or capacity.
 */
public final class PaimonCompactionDeploymentFactory implements CoordinatorCompactionDeploymentFactory {
    @Override public String providerId() { return "paimon-static"; }
    @Override public int apiVersion() { return API_VERSION; }

    @Override
    public CoordinatorCompactionDeployment prepare(Map<String, String> properties,
            IndependentPeerCredentialPolicy credentials) {
        var manifest = StaticCompactionTransport.readManifest(properties, Manifest.class);
        var policy = new StaticCompactionAdmission(ConnectorFormat.PAIMON, manifest.run().limits(),
                manifest.catalogs(), manifest.workers());
        var lease = StaticCompactionTransport.millis(manifest.run().leaseTtlMs());
        return new CoordinatorCompactionDeployment(policy::qualify, policy::grant,
                manifest.run().maxActiveRuns(), lease, roles -> {
                    var operations = roles.require(PaimonWorkerStageOperations.class);
                    return StaticCompactionTransport.start(manifest.listener(), manifest.workers(), credentials,
                            List.of(new CompactionStageControlTransport.Endpoint<>(PaimonStageExchange.PATH,
                                    PaimonStageMessages.Call.class, operations::execute)));
                }, policy.qualifiedSubset(manifest.preparedRecoveryCatalogs()).map(scope -> scope::test));
    }

    record Manifest(int version, StaticCompactionTransport.Listener listener, StaticCompactionTransport.Run run,
            List<StaticCompactionAdmission.CatalogScope> catalogs,
            List<StaticCompactionAdmission.PeerResources> workers,
            List<StaticCompactionAdmission.CatalogScope> preparedRecoveryCatalogs) {
        Manifest {
            java.util.Objects.requireNonNull(listener);
            java.util.Objects.requireNonNull(run);
            catalogs = List.copyOf(catalogs);
            workers = List.copyOf(workers);
            preparedRecoveryCatalogs = preparedRecoveryCatalogs == null
                    ? List.of() : List.copyOf(preparedRecoveryCatalogs);
            if (version != 1 || catalogs.size() > StaticCompactionTransport.MAX_PEERS
                    || workers.size() > StaticCompactionTransport.MAX_PEERS) {
                throw new IllegalArgumentException("Invalid qualified compaction manifest version or deployment bound");
            }
        }
    }

}
