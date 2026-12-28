package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.semantic.api.version.SemanticViewVersion;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;

/** Exact original definitions below the operator-selected source root. Never read a current key. */
record SemanticDefinitionObjects(ObjectLocation location, ObjectStoreAccessorProvider provider) {
    private static final int MAX_BYTES = 1_048_576;
    private static final String PREFIX = "semantic/definitions/";

    SemanticDefinitionObjects {
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(provider, "provider");
        if (location.profile().type() != provider.storageType()) {
            throw new IllegalArgumentException("Semantic definition provider differs from the selected source route");
        }
    }

    static String path(String tenant, String queryId, String sha256) {
        return tenantRoot(tenant) + Sha256Digests.sha256Hex(queryId) + "/" + sha256 + ".json";
    }

    private static String tenantRoot(String tenant) {
        return PREFIX + Sha256Digests.sha256Hex(tenant) + "/";
    }

    record Prepared(String path, ExactObjectRevision.Target target, String canonicalJson) {}

    Prepared prepare(String tenant, String queryId, SemanticViewVersion version) throws IOException {
        String path = path(tenant, queryId, version.definitionSha256());
        byte[] bytes = version.definitionJson().getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0 || bytes.length > MAX_BYTES) throw new IOException("Invalid definition size");
        var accessor = provider.accessor(location.profile());
        if (!accessor.supportsReservedPut(location) || !accessor.supportsExactVersionReads()) {
            throw new IOException("Definition storage requires versioned reserved writes and reads");
        }
        var intent = ReservedObjectTransfer.preflight(
                accessor, location, path, bytes.length, version.definitionSha256());
        return new Prepared(path, intent.target(), version.definitionJson());
    }

    ExactObjectRevision submit(Prepared prepared, MetaCallDeadline workflow) throws IOException {
        return ReservedObjectTransfer.putOriginal(provider.accessor(location.profile()), location,
                prepared.path(), prepared.target(),
                new ByteArrayInputStream(prepared.canonicalJson().getBytes(StandardCharsets.UTF_8)),
                "application/json", Duration.ofNanos(workflow.remainingNanos()));
    }

    String read(String tenant, ExactObjectRevision original, String sha256,
            MetaCallDeadline workflow, Runnable requireLive) throws IOException {
        Sha256Digests.requireSha256(sha256, "sha256");
        String relative = location.requireRevisionPath(provider.storageType(), original);
        String prefix = tenantRoot(tenant);
        if (!relative.startsWith(prefix) || !relative.substring(prefix.length()).matches(
                "[0-9a-f]{64}/" + sha256 + "[.]json")) {
            throw new IOException("Semantic definition differs from its selected tenant or content namespace");
        }
        requireLive.run();
        var accessor = provider.accessor(location.profile());
        var cancellation = ManagedExecutorFactory.newSingleThreadScheduledExecutor("semantic-definition-read");
        try {
            var bytes = ExactObjectRangeTransfer.readVerifiedReserved(accessor, location, original, sha256,
                    MAX_BYTES, size -> {
                        if (size != original.sizeBytes()) {
                            throw new IllegalStateException("Semantic definition size differs from the original");
                        }
                    }, () -> Duration.ofNanos(workflow.remainingNanos()), cancellation, requireLive);
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } finally {
            cancellation.shutdownNow();
        }
    }
}
