package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Provision packaged static providers with the exact live Worker processes. */
public enum SdkCompactionFixtureManifest {
    ICEBERG("iceberg", "iceberg-ordinary"),
    PAIMON("paimon", "paimon");

    private static final long MIB = 1024L * 1024L;

    // The SDK charges the larger of physical bytes and two 256 MiB target files for this bucket.
    private static final long WORKING_SET = 512 * MIB;

    private final String format;
    private final String role;

    SdkCompactionFixtureManifest(String format, String role) {
        this.format = format;
        this.role = role;
    }

    public String format() { return format; }
    public String workerRole() { return role; }

    public record Peer(String workerId, WorkerExecutionIdentity identity, Path token) {
        private StaticCompactionAdmission.PeerResources resources(String tenant,long actualHeap) {
            return new StaticCompactionAdmission.PeerResources(workerId, identity.admissionDomainId(),
                    identity.incarnationId(), token.toString(), Set.of(tenant), 1,
                    actualHeap, 64 * MIB, 64 * MIB, 64 * MIB);
        }
    }

    private static StaticCompactionAdmission.CatalogScope scope(CatalogExecutionBinding binding, String tenant) {
        return new StaticCompactionAdmission.CatalogScope(binding.getCatalogName(),
                binding.getCatalogIncarnationId(), binding.getCatalogRevision(),
                HexFormat.of().formatHex(binding.getConfigurationFingerprint().getDigest().toByteArray()), tenant);
    }

    public static Path write(Path root, int port, TestTlsAuthority.Identity coordinator, Path ca,
            String tenant, Map<SdkCompactionFixtureManifest, CatalogExecutionBinding> bindings,
            List<Peer> workers, boolean fixedMow,
            org.pangrova.protocol.catalog.PaimonRetainedPublication.Root lookup) throws IOException {
        return write(root, port, coordinator, ca, tenant, bindings, workers, fixedMow, lookup, false);
    }

    /** Only the explicit two-page Paimon sequence scenario narrows the signed groups-per-page budget. */
    public static Path write(Path root, int port, TestTlsAuthority.Identity coordinator, Path ca,
            String tenant, Map<SdkCompactionFixtureManifest, CatalogExecutionBinding> bindings,
            List<Peer> workers, boolean fixedMow,
            org.pangrova.protocol.catalog.PaimonRetainedPublication.Root lookup, boolean paimonSequence) throws IOException {
        return write(root, port, coordinator, ca, tenant, bindings, workers, fixedMow, lookup, paimonSequence, false);
    }

    public static Path write(Path root, int port, TestTlsAuthority.Identity coordinator, Path ca,
            String tenant, Map<SdkCompactionFixtureManifest, CatalogExecutionBinding> bindings,
            List<Peer> workers, boolean fixedMow,
            org.pangrova.protocol.catalog.PaimonRetainedPublication.Root lookup,
            boolean paimonSequence, boolean sealedOnly) throws IOException {
        return write(root,port,coordinator,ca,tenant,bindings,workers,fixedMow,lookup,paimonSequence,sealedOnly,false);
    }

    public static Path write(Path root,int port,TestTlsAuthority.Identity coordinator,Path ca,String tenant,
            Map<SdkCompactionFixtureManifest,CatalogExecutionBinding> bindings,List<Peer> workers,boolean fixedMow,
            org.pangrova.protocol.catalog.PaimonRetainedPublication.Root lookup,boolean paimonSequence,
            boolean sealedOnly,boolean enableFailedRetirement) throws IOException {
        return write(root,port,coordinator,ca,tenant,bindings,workers,fixedMow,lookup,paimonSequence,sealedOnly,enableFailedRetirement,0,0);
    }
    public static Path write(Path root,int port,TestTlsAuthority.Identity coordinator,Path ca,String tenant,
            Map<SdkCompactionFixtureManifest,CatalogExecutionBinding> bindings,List<Peer> workers,boolean fixedMow,
            org.pangrova.protocol.catalog.PaimonRetainedPublication.Root lookup,boolean paimonSequence,
            boolean sealedOnly,boolean enableFailedRetirement,int originalSdkMinimum,long originalWorkingBytes) throws IOException {
        boolean partitions=originalSdkMinimum!=0;
        if(partitions && (originalSdkMinimum<2 || originalSdkMinimum>16 || originalWorkingBytes<16*MIB || originalWorkingBytes>4096*MIB
                || bindings.size()!=1 || !bindings.containsKey(PAIMON) || fixedMow || lookup!=null || paimonSequence))
            throw new IllegalArgumentException("Invalid original SDK unbucketed Paimon fixture capacity");
        if(enableFailedRetirement&&!sealedOnly) throw new IllegalArgumentException("Unsubmitted retirement requires exact Paimon sequence scope");
        if (sealedOnly && !paimonSequence) throw new IllegalArgumentException("Sealed-only recovery requires the two-page scenario");
        if (paimonSequence && (bindings.size() != 1 || !bindings.containsKey(PAIMON) || fixedMow || lookup != null)) {
            throw new IllegalArgumentException("Two-page sequence qualification requires one ordinary Paimon deployment");
        }
        var listener = new StaticCompactionTransport.Listener("127.0.0.1", port,
                coordinator.certificateChain().toString(), coordinator.privateKey().toString(), ca.toString(),
                16, 4, 16, 2000);
        // The single Iceberg fleet must yield between groups, even on a tiny real table.
        boolean paged = bindings.size() == 1 && bindings.containsKey(ICEBERG);
        int files = partitions ? originalSdkMinimum : bindings.containsKey(ICEBERG) ? 8 : 2;
        long heap=partitions?originalWorkingBytes:WORKING_SET;
        var budget = new CompactionPlan.Budget((partitions || paged) ? 1 : paimonSequence ? 2 : 8, 65536, paged ? 5 : files,
                16 * MIB, heap, 8, 16 * MIB);
        var run = new StaticCompactionTransport.Run(bindings.size(), 120_000, budget,
                90_000, paged ? 1 : 4, 8, 10_000, 50);
        var peers = workers.stream().map(peer -> peer.resources(tenant,heap)).toList();
        var iceberg = bindings.containsKey(ICEBERG) ? new IcebergCompactionDeploymentFactory.Manifest(
                1, listener, run, new IcebergCompactionDeploymentFactory.Metadata(
                        Files.createDirectory(root.resolve("metadata")).toString(), 8 * MIB, 32 * MIB, 65536, 4),
                List.of(scope(bindings.get(ICEBERG), tenant)), peers, List.of()) : null;
        var mow = fixedMow ? List.of(new PaimonCompactionDeploymentFactory.MowCatalog(
                scope(bindings.get(PAIMON), tenant), workers.stream()
                .map(worker -> new PaimonCompactionDeploymentFactory.SourcePeer(worker.workerId(),
                        worker.identity().admissionDomainId(), worker.identity().incarnationId())).toList()))
                : List.<PaimonCompactionDeploymentFactory.MowCatalog>of();
        var recovery = lookup == null ? List.<StaticCompactionAdmission.CatalogScope>of()
                : List.of(scope(bindings.get(PAIMON), tenant));
        var reads = lookup == null ? List.<PaimonCompactionDeploymentFactory.LookupSource>of()
                : List.of(new PaimonCompactionDeploymentFactory.LookupSource(recovery.get(0),
                        lookup.tableUuid().toString(), lookup.schema(), lookup.table(), lookup.scope().tableRoot(),
                        lookup.scope().namespaceId(), lookup.schemaId(), lookup.schemaFingerprint(),
                        workers.stream().map(worker -> new PaimonCompactionDeploymentFactory.SourcePeer(
                                worker.workerId(), worker.identity().admissionDomainId(),
                                worker.identity().incarnationId())).toList()));
        var paimon = bindings.containsKey(PAIMON) ? new PaimonCompactionDeploymentFactory.Manifest(
                1, listener, run, List.of(scope(bindings.get(PAIMON), tenant)), peers,
                sealedOnly ? List.of(scope(bindings.get(PAIMON), tenant)) : recovery,
                recovery, List.of(), reads, mow, enableFailedRetirement ? List.of(scope(bindings.get(PAIMON),tenant)) : List.of()) : null;
        Object manifest;
        if (iceberg != null && paimon != null) {
            manifest = new MixedCompactionDeploymentFactory.Manifest(1, iceberg, paimon);
        } else {
            manifest = iceberg != null ? iceberg : java.util.Objects.requireNonNull(paimon);
        }
        var path = root.resolve("compaction-deployment.json");
        JsonMapperFactory.shared().writeValue(path.toFile(), manifest);
        return path;
    }
}
