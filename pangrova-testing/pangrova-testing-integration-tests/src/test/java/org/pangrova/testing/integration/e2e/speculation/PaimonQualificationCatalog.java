package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.paimon.PaimonConnectorFactory;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Operator's intended raw declaration, not a server observation or a permission to use the Worker endpoint. */
record PaimonQualificationCatalog(String name, Map<String, String> properties) {
    static final String S3_ACCESS = "PANGROVA_TEST_PAIMON_MINIO_ACCESS";
    static final String S3_SECRET = "PANGROVA_TEST_PAIMON_MINIO_SECRET";
    private static final String OSS_ACCESS = "PANGROVA_TEST_ORDINARY_OSS_ACCESS";
    private static final String OSS_SECRET = "PANGROVA_TEST_ORDINARY_OSS_SECRET";

    PaimonQualificationCatalog {
        if (!name.matches("[a-z][a-z0-9_]*")) throw new IllegalArgumentException("Invalid test catalog name");
        properties = Map.copyOf(properties);
    }

    static PaimonQualificationCatalog minio(String name, String prefix, URI endpoint) {
        return create(name, "s3://fixture-bucket/" + prefix, endpoint.toString(), "us-east-1", false);
    }

    static PaimonQualificationCatalog oss(String name, String root, String endpoint, boolean sse) {
        return create(name, root, endpoint, "cn-hangzhou", sse);
    }

    private static PaimonQualificationCatalog create(String name, String root, String endpoint, String region,
            boolean sse) {
        boolean s3 = root.startsWith("s3://");
        if (!s3 && !root.startsWith("oss://")) throw new IllegalArgumentException("Not a fixture object root");
        String prefix = s3 ? "native.storage.s3." : "native.storage.oss.";
        var values = new HashMap<String, String>();
        values.put("type", "meta");
        values.put("warehouse", root);
        values.put(prefix + "region", region);
        values.put(prefix + "endpoint", endpoint);
        values.put(prefix + "path-style-access", "true");
        values.put(prefix + "tls-enabled", Boolean.toString("https".equals(URI.create(endpoint).getScheme())));
        if (sse) values.put(prefix + "sse-type", "AES256");
        values.put(prefix + "access-key", reference(s3 ? S3_ACCESS : OSS_ACCESS));
        values.put(prefix + "secret-key", reference(s3 ? S3_SECRET : OSS_SECRET));
        return new PaimonQualificationCatalog(name, values);
    }

    private static String reference(String name) { return "${ENV:" + name + "}"; }

    String sql() {
        return "CREATE CATALOG " + name + " WITH ('connector'='paimon'," + new TreeMap<>(properties)
                .entrySet().stream().map(entry -> quote(entry.getKey()) + "=" + quote(entry.getValue()))
                .collect(Collectors.joining(",")) + ")";
    }

    private static String quote(String value) { return "'" + value.replace("'", "''") + "'"; }

    /** Bind the original input to the first revision selected by the authenticated Meta ACL view. */
    SourceCatalogDeclaration expected(ProcessMetaAuthority.Catalog current) {
        if (!"paimon".equals(current.provider()) || current.revision() != 1) {
            throw new IllegalStateException("Expected the original Paimon deployment");
        }
        var deployment = new SourceCatalogDeployment(name, current.incarnation(), current.revision());
        return new SourceCatalogDeclaration(deployment, current.provider(), properties, Set.of(ProcessSecurityAuthority.TENANT),
                new PaimonConnectorFactory().storageContract());
    }

    /** Only the four test-provider variables above; do not read the parent environment or resolve arbitrary references. */
    static Map<String, String> sdkProperties(Map<String, String> original) {
        var sdk = new HashMap<>(original);
        for (var entry : original.entrySet()) {
            String marker = entry.getValue();
            if (!marker.startsWith("${ENV:")) continue;
            String key = entry.getKey();
            String value = null;
            if ("native.storage.s3.access-key".equals(key) && reference(S3_ACCESS).equals(marker)
                    || "native.storage.s3.secret-key".equals(key) && reference(S3_SECRET).equals(marker)) {
                value = "minioadmin";
            } else if ("native.storage.oss.access-key".equals(key) && reference(OSS_ACCESS).equals(marker)
                    || "native.storage.oss.secret-key".equals(key) && reference(OSS_SECRET).equals(marker)) {
                value = "fixture";
            }
            if (value == null) throw new IllegalArgumentException("Unrecognized Paimon SDK fixture reference");
            sdk.put(key, value);
        }
        return Map.copyOf(sdk);
    }
}
