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
        return prepare(StaticCompactionTransport.readManifest(properties, Manifest.class), credentials);
    }

    static CoordinatorCompactionDeployment prepare(Manifest manifest, IndependentPeerCredentialPolicy credentials) {
        var policy = new StaticCompactionAdmission(ConnectorFormat.PAIMON, manifest.run().limits(),
                manifest.catalogs(), manifest.workers());
        var lease = StaticCompactionTransport.millis(manifest.run().leaseTtlMs());
        return new CoordinatorCompactionDeployment(policy::qualify, policy::grant,
                manifest.run().maxActiveRuns(), lease, roles -> StaticCompactionTransport.start(
                        manifest.listener(), manifest.workers(), credentials,
                        roles.withFrozenStageRead(List.of(endpoint(roles)))),
                recoveryPolicy(policy, manifest));
    }

    private static java.util.Optional<CoordinatorCompactionDeployment.PreparedRecoveryPolicy> recoveryPolicy(
            StaticCompactionAdmission admission, Manifest manifest) {
        var sealed = admission.qualifiedSubset(manifest.preparedRecoveryCatalogs());
        var preparation = admission.qualifiedSubset(manifest.metadataPreparationRecoveryCatalogs());
        if (!manifest.preparedRecoveryCatalogs().containsAll(manifest.metadataPreparationRecoveryCatalogs())) {
            throw new IllegalArgumentException("Metadata recovery requires the exact qualified sealed catalog scope");
        }
        return sealed.map(scope -> new CoordinatorCompactionDeployment.PreparedRecoveryPolicy() {
            @Override public boolean qualifies(org.pangrova.protocol.v2.CatalogExecutionBinding catalog,
                    String tenant) {
                return scope.test(catalog, tenant);
            }

            @Override public boolean qualifiesMetadataPreparation(
                    org.pangrova.protocol.v2.CatalogExecutionBinding catalog, String tenant) {
                return scope.test(catalog, tenant)
                        && preparation.filter(value -> value.test(catalog, tenant)).isPresent();
            }
        });
    }

    static CompactionStageControlTransport.Endpoint<PaimonStageMessages.Call> endpoint(
            CoordinatorStageServices roles) {
        var operations = roles.require(PaimonWorkerStageOperations.class);
        return new CompactionStageControlTransport.Endpoint<>(PaimonStageExchange.PATH,
                PaimonStageMessages.Call.class, operations::execute);
    }

    record Manifest(int version, StaticCompactionTransport.Listener listener, StaticCompactionTransport.Run run,
            List<StaticCompactionAdmission.CatalogScope> catalogs,
            List<StaticCompactionAdmission.PeerResources> workers,
            List<StaticCompactionAdmission.CatalogScope> preparedRecoveryCatalogs,
            List<StaticCompactionAdmission.CatalogScope> metadataPreparationRecoveryCatalogs) {
        Manifest(int version, StaticCompactionTransport.Listener listener, StaticCompactionTransport.Run run,
                List<StaticCompactionAdmission.CatalogScope> catalogs,
                List<StaticCompactionAdmission.PeerResources> workers,
                List<StaticCompactionAdmission.CatalogScope> preparedRecoveryCatalogs) {
            this(version, listener, run, catalogs, workers, preparedRecoveryCatalogs, List.of());
        }

        Manifest {
            java.util.Objects.requireNonNull(listener);
            java.util.Objects.requireNonNull(run);
            catalogs = List.copyOf(catalogs);
            workers = List.copyOf(workers);
            preparedRecoveryCatalogs = preparedRecoveryCatalogs == null
                    ? List.of() : List.copyOf(preparedRecoveryCatalogs);
            metadataPreparationRecoveryCatalogs = metadataPreparationRecoveryCatalogs == null
                    ? List.of() : List.copyOf(metadataPreparationRecoveryCatalogs);
            if (version != 1 || catalogs.size() > StaticCompactionTransport.MAX_PEERS
                    || workers.size() > StaticCompactionTransport.MAX_PEERS) {
                throw new IllegalArgumentException("Invalid qualified compaction manifest version or deployment bound");
            }
        }
    }

}
