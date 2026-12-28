package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.semantic.api.version.SemanticViewVersion;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** Exact original definitions below the operator-selected source root. Never read a current key. */
record SemanticDefinitionObjects(MetaSourceObjects objects) {
    private static final int MAX_BYTES = 1_048_576;
    private static final String PREFIX = "semantic/definitions/";

    static String path(String tenant, String queryId, String sha256) {
        return tenantRoot(tenant) + Sha256Digests.sha256Hex(queryId) + "/" + sha256 + ".json";
    }

    private static String tenantRoot(String tenant) {
        return PREFIX + Sha256Digests.sha256Hex(tenant) + "/";
    }

    MetaSourceObjects.Prepared prepare(String tenant, String queryId, SemanticViewVersion version) throws IOException {
        return objects.prepare(path(tenant, queryId, version.definitionSha256()),
                version.definitionJson().getBytes(StandardCharsets.UTF_8), version.definitionSha256(), MAX_BYTES);
    }

    String read(String tenant, ExactObjectRevision original, String sha256,
            MetaCallDeadline workflow, Runnable requireLive) throws IOException {
        Sha256Digests.requireSha256(sha256, "sha256");
        String relative = objects.location().requireRevisionPath(objects.provider().storageType(), original);
        String prefix = tenantRoot(tenant);
        if (!relative.startsWith(prefix) || !relative.substring(prefix.length()).matches(
                "[0-9a-f]{64}/" + sha256 + "[.]json")) {
            throw new IOException("Semantic definition differs from its selected tenant or content namespace");
        }
        var bytes = objects.read(original, sha256, MAX_BYTES, workflow, requireLive);
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
    }
}
