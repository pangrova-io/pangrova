package org.pangrova.protocol.catalog;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;

import java.util.List;
import java.util.Map;
import java.util.Locale;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergCompactionAdmissionTest {
    @ParameterizedTest
    @EnumSource(value = StorageType.class, names = {"S3", "OSS"})
    void derivesStableMaintenancePlanFromTheOriginalAcceptedPublication(StorageType provider) {
        var deployment = new SourceCatalogDeployment("lake", "catalog-identity", 7);
        var table = UUID.randomUUID();
        var tableUuid = UUID.randomUUID();
        var scope = new CatalogObjectMembership.Scope("a".repeat(64),
                provider.name().toLowerCase(Locale.ROOT) + "://bucket/warehouse/db/items");
        var original = new CatalogWriteObjectReservation.Plan("query", "b".repeat(64), deployment, "tenant",
                "db", "items", table, tableUuid, -1, provider, scope);
        var metadata = new CatalogObjectMembership.Receipt(scope.namespaceId(),
                scope.tableRoot() + "/metadata/v1.metadata.json", "original-version", 400, "c".repeat(64));
        var digest = CatalogObjectMembership.retained(scope, List.of(metadata).iterator()).digest(scope);
        var parent = new IcebergCatalogPublication.Retained(original, metadata.uri(), 89, 1, digest,
                Map.of(metadata.uri(), metadata));
        var admitted = new ConnectorMaintenanceRun(table, UUID.randomUUID(), "maintenance-coordinator", 4, "before");
        var input = new IcebergCompactionAdmission("owner", admitted, parent);
        var plan = input.plan();
        assertThat(new IcebergCompactionAdmission("owner", admitted, parent).plan()).isEqualTo(plan);
        assertThat(plan.executionId()).isEqualTo(admitted.runId().toString());
        assertThat(plan.fingerprint()).matches("[0-9a-f]{64}").isNotEqualTo(original.fingerprint());
        assertThat(plan.deployment()).isEqualTo(deployment);
        assertThat(plan.tenant()).isEqualTo(original.tenant());
        assertThat(plan.qualifiedTable()).isEqualTo(original.qualifiedTable());
        assertThat(plan.controlTableId()).isEqualTo(table);
        assertThat(plan.tableUuid()).isEqualTo(tableUuid);
        assertThat(plan.baseSnapshot()).isEqualTo(parent.snapshot());
        assertThat(plan.provider()).isEqualTo(provider);
        assertThat(plan.scope()).isEqualTo(scope);

        var later = new ConnectorMaintenanceRun(table, UUID.randomUUID(), "maintenance-coordinator", 5, "before");
        assertThat(new IcebergCompactionAdmission("owner", later, parent).plan().fingerprint())
                .isNotEqualTo(plan.fingerprint());
    }
}
