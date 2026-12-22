package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** One bounded host and authenticated listener for an explicitly shared Iceberg and Paimon fleet. */
public final class MixedCompactionDeploymentFactory implements CoordinatorCompactionDeploymentFactory {
    @Override public String providerId() { return "mixed-static"; }
    @Override public int apiVersion() { return API_VERSION; }

    @Override
    public CoordinatorCompactionDeployment prepare(Map<String, String> properties,
            IndependentPeerCredentialPolicy credentials) {
        var manifest = StaticCompactionTransport.readManifest(properties, Manifest.class);
        var fleet = manifest.iceberg();
        var iceberg = IcebergCompactionDeploymentFactory.prepare(fleet, credentials);
        var paimon = PaimonCompactionDeploymentFactory.prepare(manifest.paimon(), credentials);
        var formats = Map.of(ConnectorFormat.ICEBERG.formatName(), iceberg,
                ConnectorFormat.PAIMON.formatName(), paimon);
        return new CoordinatorCompactionDeployment(
                target -> Optional.ofNullable(formats.get(target.physical().format()))
                        .flatMap(owner -> owner.policy().qualify(target)),
                (worker, security, work) -> Optional.ofNullable(
                        formats.get(work.attempt().plan().table().format()))
                        .flatMap(owner -> owner.grants().grant(worker, security, work)),
                iceberg.maxActiveRuns(), iceberg.leaseTtl(),
                roles -> StaticCompactionTransport.start(fleet.listener(), fleet.workers(), credentials,
                        roles.withFrozenStageRead(List.of(IcebergCompactionDeploymentFactory.endpoint(roles),
                                PaimonCompactionDeploymentFactory.endpoint(roles)))),
                paimon.preparedRecovery(), iceberg.ordinaryIceberg(), paimon.paimonMow(), Optional.empty(),
                paimon.paimonDynamicHash(), paimon.paimonLookupMor());
    }

    record Manifest(int version, IcebergCompactionDeploymentFactory.Manifest iceberg,
            PaimonCompactionDeploymentFactory.Manifest paimon) {
        Manifest {
            Objects.requireNonNull(iceberg, "Iceberg deployment");
            Objects.requireNonNull(paimon, "Paimon deployment");
            if (version != 1 || !iceberg.listener().equals(paimon.listener()) || !iceberg.run().equals(paimon.run())
                    || !iceberg.workers().equals(paimon.workers())) {
                throw new IllegalArgumentException(
                        "Mixed compaction requires one listener, run budget and Worker fleet");
            }
            var names = iceberg.catalogs().stream().map(StaticCompactionAdmission.CatalogScope::name)
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            if (paimon.catalogs().stream().anyMatch(scope -> names.contains(scope.name()))) {
                throw new IllegalArgumentException("Mixed compaction catalog names must have a single format owner");
            }
        }
    }
}
