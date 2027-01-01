package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.client.enums.ResultProtocol;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/** Managed business catalog for the original Dataset and model process cases, not an external JDBC catalog. */
final class ManagedDatasetCatalogFixture {
    private ManagedDatasetCatalogFixture() {}

    static void declare(IndependentLocalProcesses processes, IndependentStageStorage storage, String catalog,
            String bucket, String prefix) throws Exception {
        processes.command(createStatement(catalog, properties(storage, catalog, bucket, prefix)), ResultProtocol.GRPC_TLS);
        requireEmptyNamespace(processes, catalog, "default");
    }

    static Map<String, String> properties(IndependentStageStorage storage, String catalog, String bucket, String prefix) {
        if (!catalog.matches("[a-z][a-z0-9_]*") || !prefix.matches("[a-z][a-z0-9-]*")
                || !(bucket.equals(storage.sourceBucket()) || bucket.equals(storage.managedBucket()))
                || !"https".equals(storage.directEndpoint().getScheme())) {
            throw new IllegalArgumentException("Expected this fixture's exact TLS storage and managed catalog");
        }
        var properties = new java.util.LinkedHashMap<String, String>();
        properties.put("type", "meta");
        properties.put("warehouse", "s3://" + bucket + "/" + prefix);
        properties.put("native.storage.s3.endpoint", storage.directEndpoint().toString());
        properties.put("native.storage.s3.region", "us-east-1");
        properties.put("native.storage.s3.path-style-access", "true");
        properties.put("native.storage.s3.tls-enabled", "true");
        properties.put("native.storage.s3.access-key", "${ENV:AWS_ACCESS_KEY_ID}");
        properties.put("native.storage.s3.secret-key", "${ENV:AWS_SECRET_ACCESS_KEY}");
        return java.util.Collections.unmodifiableMap(properties);
    }

    static Map<String, String> nativeProperties(NativeProofRoles roles, String catalog) {
        if (!catalog.matches("[a-z][a-z0-9_]*")
                || !roles.warehouse().equals("s3://" + roles.dataBucket() + "/warehouse")
                || roles.dataProperties().keySet().stream().anyMatch(k -> !k.startsWith("native.storage.s3."))) {
            throw new IllegalArgumentException("Unexpected native catalog or local warehouse");
        }
        var properties = new java.util.LinkedHashMap<String, String>();
        properties.put("type", "meta");
        properties.put("warehouse", roles.warehouse());
        properties.putAll(new java.util.TreeMap<>(roles.dataProperties()));
        return java.util.Collections.unmodifiableMap(properties);
    }

    static String createStatement(String catalog, Map<String, String> properties) {
        return "CREATE CATALOG " + catalog + " WITH ('connector'='iceberg'," + properties.entrySet().stream()
                .map(e -> "'" + e.getKey() + "'='" + e.getValue().replace("'", "''") + "'")
                .collect(java.util.stream.Collectors.joining(",")) + ")";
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
        return emptySource(processes, storage, catalog, reportDirectory, null);
    }

    static Path emptySource(IndependentLocalProcesses processes, IndependentStageStorage storage, String catalog,
            Path reportDirectory, NativeProofRoles local) throws Exception {
        var declaration = processes.sourceDeclaration(catalog);
        var deployment = declaration.deployment();
        String bucket = local == null ? storage.sourceBucket() : local.dataBucket();
        var warehouse = "s3://" + bucket + "/warehouse";
        if (local != null && !nativeProperties(local, catalog).equals(declaration.properties())) {
            throw new IllegalStateException("Enrolled native catalog differs from the authorized local warehouse");
        }
        var roster = local == null
                ? storage.objects().listObjectVersions(r -> r.bucket(bucket).prefix("warehouse/"))
                : local.warehouseVersions();
        if (!Boolean.FALSE.equals(roster.isTruncated()) || !roster.versions().isEmpty() || !roster.deleteMarkers().isEmpty()) {
            throw new IllegalStateException("Original source prefix is not independently proved empty");
        }
        return Files.writeString(Files.createTempFile(reportDirectory, "managed-source-", ".txt"),
                deployment + " warehouse=" + warehouse + " namespace=default tables=0 versions=0 markers=0");
    }
}
