package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.query.statement.PaimonWorkerStageOperations;
import org.pangrova.protocol.catalog.PaimonStageMessages;
import org.pangrova.protocol.catalog.PaimonStageExchange;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.HashSet;
import java.util.Objects;
import java.util.function.BiFunction;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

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
                recoveryPolicy(policy, manifest), List.of(),
                manifest.mowCatalogs().stream().map(scope -> scope.qualification(policy)).toList(),
                java.util.Optional.empty(),
                manifest.dynamicSources().stream().map(source -> source.qualification(manifest, policy)).toList(),
                manifest.lookupSources().stream().map(source -> source.qualification(manifest, policy)).toList());
    }

    private static java.util.Optional<CoordinatorCompactionDeployment.PreparedRecoveryPolicy> recoveryPolicy(
            StaticCompactionAdmission admission, Manifest manifest) {
        var sealed = admission.qualifiedSubset(manifest.preparedRecoveryCatalogs());
        var preparation = admission.qualifiedSubset(manifest.metadataPreparationRecoveryCatalogs());
        var abandoned = admission.qualifiedSubset(manifest.abandonedPreparationCatalogs());
        if (!manifest.preparedRecoveryCatalogs().containsAll(manifest.abandonedPreparationCatalogs())
                || !manifest.preparedRecoveryCatalogs().containsAll(manifest.metadataPreparationRecoveryCatalogs())) {
            throw new IllegalArgumentException("Metadata recovery requires the exact qualified sealed catalog scope");
        }
        return sealed.map(scope -> new CoordinatorCompactionDeployment.PreparedRecoveryPolicy() {
            @Override public boolean qualifies(org.pangrova.protocol.v2.CatalogExecutionBinding catalog,
                    String tenant) {
                return scope.test(catalog, tenant);
            }

            @Override public boolean qualifiesUnsubmittedRetirement(org.pangrova.protocol.v2.CatalogExecutionBinding catalog, String tenant) {
                return scope.test(catalog, tenant) && abandoned.filter(value -> value.test(catalog, tenant)).isPresent();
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
            List<DynamicSource> dynamicSources, List<LookupSource> lookupSources, List<MowCatalog> mowCatalogs,
            List<StaticCompactionAdmission.CatalogScope> abandonedPreparationCatalogs) {
        Manifest(int version, StaticCompactionTransport.Listener listener, StaticCompactionTransport.Run run,
                List<StaticCompactionAdmission.CatalogScope> catalogs,List<StaticCompactionAdmission.PeerResources> workers,
                List<StaticCompactionAdmission.CatalogScope> preparedRecoveryCatalogs,
                List<StaticCompactionAdmission.CatalogScope> metadataPreparationRecoveryCatalogs,
                List<DynamicSource> dynamicSources,List<LookupSource> lookupSources,List<MowCatalog> mowCatalogs) {
            this(version,listener,run,catalogs,workers,preparedRecoveryCatalogs,metadataPreparationRecoveryCatalogs,
                    dynamicSources,lookupSources,mowCatalogs,List.of());
        }
        Manifest {
            abandonedPreparationCatalogs=abandonedPreparationCatalogs==null?List.of():List.copyOf(abandonedPreparationCatalogs);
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
            mowCatalogs = mowCatalogs == null ? List.of() : List.copyOf(mowCatalogs);
            long sources = (long) dynamicSources.size() + lookupSources.size() + mowCatalogs.size();
            if (version != 1 || catalogs.size() > StaticCompactionTransport.MAX_PEERS
                    || sources > StaticCompactionTransport.MAX_PEERS
                    || workers.size() > StaticCompactionTransport.MAX_PEERS) {
                throw new IllegalArgumentException("Invalid qualified compaction manifest version or deployment bound");
            }
            var available = new HashSet<>(catalogs);
            for (var scope : mowCatalogs) {
                if (!available.remove(scope.catalog())) {
                    throw new IllegalArgumentException("MOW requires a unique exact qualified Paimon catalog");
                }
            }
        }
    }

    record SourcePeer(String workerId, String admissionDomainId, String incarnationId) {}

    private static <P> Set<P> qualifiedPeers(StaticCompactionAdmission admission,
            StaticCompactionAdmission.CatalogScope catalog, List<SourcePeer> workers,
            BiFunction<String, WorkerExecutionIdentity, P> toPeer) {
        var peers = new HashSet<P>();
        for (var peer : workers) {
            var identity = new WorkerExecutionIdentity(peer.admissionDomainId(), peer.incarnationId());
            var key = new StaticCompactionAdmission.PeerKey(peer.workerId(), identity);
            if (!admission.permitsPeer(key, catalog.tenant()) || !peers.add(toPeer.apply(peer.workerId(), identity))) {
                throw new IllegalArgumentException(
                        "Paimon Worker is not a unique original qualified peer for this tenant");
            }
        }
        return Set.copyOf(peers);
    }

    /** An explicit fixed-bucket merge-on-write role, independent of successor recovery authority. */
    record MowCatalog(StaticCompactionAdmission.CatalogScope catalog, List<SourcePeer> workers) {
        MowCatalog {
            Objects.requireNonNull(catalog);
            workers = List.copyOf(workers);
            if (workers.isEmpty() || workers.size() > StaticCompactionTransport.MAX_PEERS) {
                throw new IllegalArgumentException("Invalid qualified MOW Paimon Worker subset");
            }
        }

        PaimonMowCompactionQualification qualification(StaticCompactionAdmission admission) {
            return new PaimonMowCompactionQualification(catalog.binding(ConnectorFormat.PAIMON), catalog.tenant(),
                    qualifiedPeers(admission, catalog, workers, PaimonMowCompactionQualification.Peer::new));
        }
    }

    /** Explicit immutable SDK table scope and the exact already provisioned dynamic Worker subset. */
    record DynamicSource(StaticCompactionAdmission.CatalogScope catalog, String tableUuid, String schema,
            String table, String tableRoot, String namespaceSha256, long schemaId, String schemaSha256,
            List<SourcePeer> workers) {
        DynamicSource {
            java.util.Objects.requireNonNull(catalog);
            workers = List.copyOf(workers);
            if (workers.isEmpty() || workers.size() > StaticCompactionTransport.MAX_PEERS || schemaId != 0) {
                throw new IllegalArgumentException("Invalid qualified dynamic Paimon source");
            }
        }

        PaimonDynamicHashCompactionQualification qualification(Manifest manifest, StaticCompactionAdmission admission) {
            if (!manifest.catalogs().contains(catalog)
                    || !manifest.metadataPreparationRecoveryCatalogs().contains(catalog)) {
                throw new IllegalArgumentException("Dynamic Paimon requires separately qualified original recovery");
            }
            var peers = qualifiedPeers(admission, catalog, workers, PaimonDynamicHashCompactionQualification.Peer::new);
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
            List<SourcePeer> workers) {
        LookupSource {
            java.util.Objects.requireNonNull(catalog);
            workers = List.copyOf(workers);
            if (workers.isEmpty() || workers.size() > StaticCompactionTransport.MAX_PEERS || schemaId < 0) {
                throw new IllegalArgumentException("Invalid qualified LOOKUP Paimon source");
            }
        }

        PaimonLookupMorCompactionQualification qualification(Manifest manifest, StaticCompactionAdmission admission) {
            if (!manifest.catalogs().contains(catalog)
                    || !manifest.metadataPreparationRecoveryCatalogs().contains(catalog)) {
                throw new IllegalArgumentException("LOOKUP Paimon requires separately qualified original recovery");
            }
            var peers = qualifiedPeers(admission, catalog, workers, PaimonLookupMorCompactionQualification.Peer::new);
            var root = new org.pangrova.protocol.catalog.PaimonRetainedPublication.Root(
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                            catalog.name(), catalog.incarnation(), catalog.revision()),
                    catalog.tenant(), java.util.UUID.fromString(tableUuid), "main", schema, table,
                    new org.pangrova.protocol.catalog.CatalogObjectMembership.Scope(namespaceSha256, tableRoot),
                    schemaId, schemaSha256);
            return new PaimonLookupMorCompactionQualification(catalog.binding(ConnectorFormat.PAIMON), root, peers);
        }
    }
}
