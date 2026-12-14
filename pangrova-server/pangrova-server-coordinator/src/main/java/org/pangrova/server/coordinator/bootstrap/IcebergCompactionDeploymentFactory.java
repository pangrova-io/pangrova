package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.query.statement.IcebergWorkerStageOperations;
import org.pangrova.protocol.catalog.IcebergCompactionFinalizationFormat;
import org.pangrova.protocol.catalog.IcebergStageExchange;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Independent retained ordinary Iceberg deployment. No Paimon stage or recovery capability is implied. */
public final class IcebergCompactionDeploymentFactory implements CoordinatorCompactionDeploymentFactory {
    @Override public String providerId() { return "iceberg-static"; }
    @Override public int apiVersion() { return API_VERSION; }

    @Override
    public CoordinatorCompactionDeployment prepare(Map<String, String> properties,
            IndependentPeerCredentialPolicy credentials) {
        return prepare(StaticCompactionTransport.readManifest(properties, Manifest.class), credentials);
    }

    static CoordinatorCompactionDeployment prepare(Manifest manifest, IndependentPeerCredentialPolicy credentials) {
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
        var sorted = manifest.provisionedSort();
        var deleteAware = manifest.provisionedDeleteAware();
        var scopes = manifest.catalogs().stream().map(scope -> new IcebergCompactionQualification(
                scope.binding(ConnectorFormat.ICEBERG), scope.tenant(), metadata, sorted,
                deleteAware.getOrDefault(scope, Set.of()))).toList();
        var lease = StaticCompactionTransport.millis(manifest.run().leaseTtlMs());
        return new CoordinatorCompactionDeployment(admission::qualify, admission::grant,
                manifest.run().maxActiveRuns(), lease, roles -> StaticCompactionTransport.start(
                        manifest.listener(), manifest.workers(), credentials,
                        roles.withFrozenStageRead(List.of(endpoint(roles)))),
                Optional.empty(), scopes);
    }

    static CompactionStageControlTransport.Endpoint<IcebergStageExchange.Call> endpoint(
            CoordinatorStageServices roles) {
        var operations = roles.require(IcebergWorkerStageOperations.class);
        return new CompactionStageControlTransport.Endpoint<>(IcebergStageExchange.PATH,
                IcebergStageExchange.Call.class, operations::execute);
    }

    record Manifest(int version, StaticCompactionTransport.Listener listener, StaticCompactionTransport.Run run,
            Metadata metadata, List<StaticCompactionAdmission.CatalogScope> catalogs,
            List<StaticCompactionAdmission.PeerResources> workers, List<SortPeer> nativeSort,
            List<DeleteAwarePeer> deleteAware) {
        Manifest(int version, StaticCompactionTransport.Listener listener, StaticCompactionTransport.Run run,
                Metadata metadata, List<StaticCompactionAdmission.CatalogScope> catalogs,
                List<StaticCompactionAdmission.PeerResources> workers, List<SortPeer> nativeSort) {
            this(version, listener, run, metadata, catalogs, workers, nativeSort, List.of());
        }
        Manifest {
            java.util.Objects.requireNonNull(listener);
            java.util.Objects.requireNonNull(run);
            java.util.Objects.requireNonNull(metadata);
            catalogs = List.copyOf(catalogs);
            workers = List.copyOf(workers);
            nativeSort = nativeSort == null ? List.of() : List.copyOf(nativeSort);
            deleteAware = deleteAware == null ? List.of() : List.copyOf(deleteAware);
            if (version != 1 || catalogs.size() > StaticCompactionTransport.MAX_PEERS
                    || workers.size() > StaticCompactionTransport.MAX_PEERS || nativeSort.size() > workers.size()
                    || deleteAware.size() > StaticCompactionTransport.MAX_PEERS) {
                throw new IllegalArgumentException("Invalid Iceberg manifest version or deployment bound");
            }
        }
        Map<StaticCompactionAdmission.CatalogScope, Set<IcebergCompactionQualification.Peer>> provisionedDeleteAware() {
            var result = new java.util.HashMap<StaticCompactionAdmission.CatalogScope,
                    Set<IcebergCompactionQualification.Peer>>();
            var existing = workers.stream().collect(java.util.stream.Collectors.toMap(
                    worker -> new IcebergCompactionQualification.Peer(worker.workerId(), worker.key().identity()),
                    java.util.function.Function.identity()));
            for (var entry : deleteAware) {
                var peer = new IcebergCompactionQualification.Peer(entry.workerId(),
                        new WorkerExecutionIdentity(entry.admissionDomainId(), entry.incarnationId()));
                var actual = existing.get(peer);
                var catalog = entry.catalog();
                if (actual == null || !catalogs.contains(catalog) || !actual.tenants().contains(catalog.tenant())
                        || !result.computeIfAbsent(catalog, ignored -> new java.util.HashSet<>()).add(peer)) {
                    throw new IllegalArgumentException("Delete-aware compaction requires an exact original"
                            + " Worker and catalog qualification");
                }
            }
            return result.entrySet().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                    Map.Entry::getKey, entry -> Set.copyOf(entry.getValue())));
        }

        Map<IcebergCompactionQualification.Peer, NativeSortBudget> provisionedSort() {
            var result = new java.util.HashMap<IcebergCompactionQualification.Peer, NativeSortBudget>();
            var existing = workers.stream().collect(java.util.stream.Collectors.toMap(
                    worker -> new IcebergCompactionQualification.Peer(worker.workerId(), worker.key().identity()),
                    java.util.function.Function.identity()));
            for (var entry : nativeSort) {
                var peer = new IcebergCompactionQualification.Peer(entry.workerId(),
                        new WorkerExecutionIdentity(entry.admissionDomainId(), entry.incarnationId()));
                var actual = existing.get(peer);
                var budget = entry.budget();
                if (actual == null || budget == null || budget.driverSlots() > actual.cpuSlots()
                        || Math.addExact(budget.sdkSpoolBytes(), budget.veloxSpillBytes()) > actual.spoolBytes()
                        || result.putIfAbsent(peer, budget) != null) {
                    throw new IllegalArgumentException("Native sort requires an exact bounded original Worker");
                }
            }
            return Map.copyOf(result);
        }
    }

    record DeleteAwarePeer(String workerId, String admissionDomainId, String incarnationId,
            StaticCompactionAdmission.CatalogScope catalog) {}

    record SortPeer(String workerId, String admissionDomainId, String incarnationId, NativeSortBudget budget) {}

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
