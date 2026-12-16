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
                recoveryPolicy(policy, manifest), List.of(), List.of(), java.util.Optional.empty(),
                manifest.dynamicSources().stream().map(source -> source.qualification(manifest)).toList(),
                manifest.lookupSources().stream().map(source -> source.qualification(manifest)).toList());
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
            List<StaticCompactionAdmission.CatalogScope> metadataPreparationRecoveryCatalogs,
            List<DynamicSource> dynamicSources, List<LookupSource> lookupSources) {
        Manifest(int version, StaticCompactionTransport.Listener listener, StaticCompactionTransport.Run run,
                List<StaticCompactionAdmission.CatalogScope> catalogs,
                List<StaticCompactionAdmission.PeerResources> workers,
                List<StaticCompactionAdmission.CatalogScope> preparedRecoveryCatalogs,
                List<StaticCompactionAdmission.CatalogScope> metadataPreparationRecoveryCatalogs,
                List<DynamicSource> dynamicSources) {
            this(version, listener, run, catalogs, workers, preparedRecoveryCatalogs,
                    metadataPreparationRecoveryCatalogs, dynamicSources, List.of());
        }

        Manifest(int version, StaticCompactionTransport.Listener listener, StaticCompactionTransport.Run run,
                List<StaticCompactionAdmission.CatalogScope> catalogs,
                List<StaticCompactionAdmission.PeerResources> workers,
                List<StaticCompactionAdmission.CatalogScope> preparedRecoveryCatalogs,
                List<StaticCompactionAdmission.CatalogScope> metadataPreparationRecoveryCatalogs) {
            this(version, listener, run, catalogs, workers, preparedRecoveryCatalogs,
                    metadataPreparationRecoveryCatalogs, List.of());
        }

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
            dynamicSources = dynamicSources == null ? List.of() : List.copyOf(dynamicSources);
            lookupSources = lookupSources == null ? List.of() : List.copyOf(lookupSources);
            if (version != 1 || catalogs.size() > StaticCompactionTransport.MAX_PEERS
                    || dynamicSources.size() + lookupSources.size() > StaticCompactionTransport.MAX_PEERS
                    || workers.size() > StaticCompactionTransport.MAX_PEERS) {
                throw new IllegalArgumentException("Invalid qualified compaction manifest version or deployment bound");
            }
        }
    }

    /** Explicit immutable SDK table scope and the exact already provisioned dynamic Worker subset. */
    record DynamicSource(StaticCompactionAdmission.CatalogScope catalog, String tableUuid, String schema,
            String table, String tableRoot, String namespaceSha256, long schemaId, String schemaSha256,
            List<DynamicPeer> workers) {
        DynamicSource {
            java.util.Objects.requireNonNull(catalog);
            workers = List.copyOf(workers);
            if (workers.isEmpty() || workers.size() > StaticCompactionTransport.MAX_PEERS || schemaId != 0) {
                throw new IllegalArgumentException("Invalid qualified dynamic Paimon source");
            }
        }

        PaimonDynamicHashCompactionQualification qualification(Manifest manifest) {
            if (!manifest.catalogs().contains(catalog)
                    || !manifest.metadataPreparationRecoveryCatalogs().contains(catalog)) {
                throw new IllegalArgumentException("Dynamic Paimon requires separately qualified original recovery");
            }
            var peers = new java.util.HashSet<PaimonDynamicHashCompactionQualification.Peer>();
            for (var peer : workers) {
                var identity = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                        peer.admissionDomainId(), peer.incarnationId());
                var registered = manifest.workers().stream().anyMatch(worker ->
                        worker.key().equals(new StaticCompactionAdmission.PeerKey(peer.workerId(), identity))
                                && worker.tenants().contains(catalog.tenant()));
                if (!registered || !peers.add(new PaimonDynamicHashCompactionQualification.Peer(
                        peer.workerId(), identity))) {
                    throw new IllegalArgumentException("Dynamic Paimon Worker is not an original qualified peer");
                }
            }
            var root = new org.pangrova.protocol.catalog.PaimonRetainedPublication.Root(
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                            catalog.name(), catalog.incarnation(), catalog.revision()),
                    catalog.tenant(), java.util.UUID.fromString(tableUuid), "main", schema, table,
                    new org.pangrova.protocol.catalog.CatalogObjectMembership.Scope(namespaceSha256, tableRoot),
                    schemaId, schemaSha256);
            return new PaimonDynamicHashCompactionQualification(catalog.binding(ConnectorFormat.PAIMON), root, peers);
        }
    }

    /** Explicit immutable SDK table scope and the exact already provisioned LOOKUP Worker subset. */
    record LookupSource(StaticCompactionAdmission.CatalogScope catalog, String tableUuid, String schema,
            String table, String tableRoot, String namespaceSha256, long schemaId, String schemaSha256,
            List<LookupPeer> workers) {
        LookupSource {
            java.util.Objects.requireNonNull(catalog);
            workers = List.copyOf(workers);
            if (workers.isEmpty() || workers.size() > StaticCompactionTransport.MAX_PEERS || schemaId < 0) {
                throw new IllegalArgumentException("Invalid qualified LOOKUP Paimon source");
            }
        }

        PaimonLookupMorCompactionQualification qualification(Manifest manifest) {
            if (!manifest.catalogs().contains(catalog)
                    || !manifest.metadataPreparationRecoveryCatalogs().contains(catalog)) {
                throw new IllegalArgumentException("LOOKUP Paimon requires separately qualified original recovery");
            }
            var peers = new java.util.HashSet<PaimonLookupMorCompactionQualification.Peer>();
            for (var peer : workers) {
                var identity = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                        peer.admissionDomainId(), peer.incarnationId());
                var registered = manifest.workers().stream().anyMatch(worker ->
                        worker.key().equals(new StaticCompactionAdmission.PeerKey(peer.workerId(), identity))
                                && worker.tenants().contains(catalog.tenant()));
                if (!registered || !peers.add(new PaimonLookupMorCompactionQualification.Peer(
                        peer.workerId(), identity))) {
                    throw new IllegalArgumentException("LOOKUP Paimon Worker is not an original qualified peer");
                }
            }
            var root = new org.pangrova.protocol.catalog.PaimonRetainedPublication.Root(
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                            catalog.name(), catalog.incarnation(), catalog.revision()),
                    catalog.tenant(), java.util.UUID.fromString(tableUuid), "main", schema, table,
                    new org.pangrova.protocol.catalog.CatalogObjectMembership.Scope(namespaceSha256, tableRoot),
                    schemaId, schemaSha256);
            return new PaimonLookupMorCompactionQualification(catalog.binding(ConnectorFormat.PAIMON), root, peers);
        }
    }

    record DynamicPeer(String workerId, String admissionDomainId, String incarnationId) {}

    record LookupPeer(String workerId, String admissionDomainId, String incarnationId) {}

}
