package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.client.enums.ResultProtocol;

import java.nio.file.Files;
import java.nio.file.Path;

/** Managed business catalog for the original Dataset and model process cases, not an external JDBC catalog. */
final class ManagedDatasetCatalogFixture {
    private ManagedDatasetCatalogFixture() {}

    static void declare(IndependentLocalProcesses processes, IndependentStageStorage storage, String catalog,
            String bucket, String prefix) throws Exception {
        if (!catalog.matches("[a-z][a-z0-9_]*") || !prefix.matches("[a-z][a-z0-9-]*")
                || !(bucket.equals(storage.sourceBucket()) || bucket.equals(storage.managedBucket()))
                || !"https".equals(storage.directEndpoint().getScheme())) {
            throw new IllegalArgumentException("Expected this fixture's exact TLS storage and managed catalog");
        }
        processes.command("CREATE CATALOG " + catalog + " WITH ('connector'='iceberg','type'='meta',"
                + "'warehouse'='s3://" + bucket + "/" + prefix + "',"
                + "'native.storage.s3.endpoint'='" + storage.directEndpoint() + "',"
                + "'native.storage.s3.region'='us-east-1','native.storage.s3.path-style-access'='true',"
                + "'native.storage.s3.tls-enabled'='true',"
                + "'native.storage.s3.access-key'='${ENV:AWS_ACCESS_KEY_ID}',"
                + "'native.storage.s3.secret-key'='${ENV:AWS_SECRET_ACCESS_KEY}')", ResultProtocol.GRPC_TLS);
        requireEmptyNamespace(processes, catalog, "default");
    }

    static void requireEmptyNamespace(IndependentLocalProcesses processes, String catalog, String schema)
            throws Exception {
        if (!catalog.matches("[a-z][a-z0-9_]*") || !schema.matches("[a-z][a-z0-9_]*")) {
            throw new IllegalArgumentException("Expected a fixture catalog and schema");
        }
        String namespace = catalog + "." + schema;
        processes.command("CREATE SCHEMA IF NOT EXISTS " + namespace, ResultProtocol.GRPC_TLS);
        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                var rows = sql.executeQuery("SHOW TABLES IN " + namespace)) {
            org.assertj.core.api.Assertions.assertThat(rows.next()).isFalse();
        }
    }

    static Path emptySource(IndependentLocalProcesses processes, IndependentStageStorage storage, String catalog,
            Path reportDirectory) throws Exception {
        var deployment = processes.sourceDeclaration(catalog).deployment();
        var warehouse = "s3://" + storage.sourceBucket() + "/warehouse";
        var roster = storage.objects().listObjectVersions(r -> r.bucket(storage.sourceBucket()).prefix("warehouse/"));
        if (!Boolean.FALSE.equals(roster.isTruncated()) || !roster.versions().isEmpty() || !roster.deleteMarkers().isEmpty()) {
            throw new IllegalStateException("Original source prefix is not independently proved empty");
        }
        return Files.writeString(Files.createTempFile(reportDirectory, "managed-source-", ".txt"),
                deployment + " warehouse=" + warehouse + " namespace=default tables=0 versions=0 markers=0");
    }
}
