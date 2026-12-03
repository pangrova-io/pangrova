package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.List;
import java.util.Optional;
import java.util.Objects;
import java.util.UUID;

/** Physical one-submission reservation tied to one original durable write intent, not a publication or GC receipt. */
public record CatalogWriteObjectReservation(UUID id, Plan plan, String uri, long bytes, String sha256) {
    private static final int MAX_NAME_BYTES = 255;
    private static final int MAX_URI_BYTES = 8192;

    public record Plan(String executionId, String fingerprint, SourceCatalogDeployment deployment,
            String tenant, String schema, String table, UUID controlTableId, UUID tableUuid, long baseSnapshot,
            StorageType provider, CatalogObjectMembership.Scope scope) {
        public Plan {
            text(executionId, MAX_NAME_BYTES);
            text(tenant, MAX_NAME_BYTES);
            text(schema, MAX_NAME_BYTES);
            text(table, MAX_NAME_BYTES);
            Objects.requireNonNull(deployment);
            Objects.requireNonNull(controlTableId);
            Objects.requireNonNull(tableUuid);
            Objects.requireNonNull(scope);
            if (!Sha256Digests.isSha256Hex(fingerprint) || !Sha256Digests.isSha256Hex(scope.namespaceId())
                    || baseSnapshot < -1 || (provider != StorageType.S3 && provider != StorageType.OSS)) {
                throw new IllegalArgumentException("Invalid original catalog write object plan");
            }
            StorageObjectScope.canonical(provider.name().toLowerCase(Locale.ROOT), scope.tableRoot());
        }

        public String qualifiedTable() { return schema + "." + table; }
    }

    public CatalogWriteObjectReservation {
        Objects.requireNonNull(id);
        Objects.requireNonNull(plan);
        text(uri, MAX_URI_BYTES);
        StorageObjectScope.object(plan.provider().name().toLowerCase(Locale.ROOT), plan.scope().tableRoot(), uri);
        new ExactObjectRevision.Target(plan.provider(), plan.scope().namespaceId(), key(uri), bytes);
        if (!Sha256Digests.isSha256Hex(sha256)) throw new IllegalArgumentException("Invalid reserved object digest");
    }

    public String objectKey() { return key(uri); }

    /** The original provider acknowledgement must match every immutable target field. */
    public void requireRevision(ExactObjectRevision original) {
        if (plan.provider() != original.provider()
                || !Sha256Digests.equalSha256(plan.scope().namespaceId(), original.scopeSha256())
                || !objectKey().equals(original.objectKey()) || bytes != original.sizeBytes()) {
            throw new IllegalArgumentException("Original provider acknowledgement differs from durable reservation");
        }
    }

    /** The original version and independent content digest must both be established. */
    public CatalogObjectMembership.Receipt verified(ExactObjectRevision original, String observedDigest) {
        requireRevision(original);
        if (!Sha256Digests.equalSha256(sha256, observedDigest)) {
            throw new IllegalArgumentException("Verified object bytes differ from the original reserved digest");
        }
        return new CatalogObjectMembership.Receipt(plan.scope().namespaceId(), uri,
                original.versionId(), bytes, sha256);
    }

    private static String key(String uri) { return URI.create(uri).getPath().substring(1); }

    private static void text(String value, int max) {
        if (value == null || value.isBlank() || value.indexOf('\0') >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)
                || value.getBytes(StandardCharsets.UTF_8).length > max) {
            throw new IllegalArgumentException("Invalid catalog write object identity");
        }
    }

    /** Original durable state, not inferred from an object-store lookup. */
    public record Recorded(CatalogWriteObjectReservation slot, CatalogWriteObjectState state,
            Optional<ExactObjectRevision> original) {
        public Recorded {
            Objects.requireNonNull(slot);
            Objects.requireNonNull(state);
            Objects.requireNonNull(original);
            if (original.isPresent() != (state == CatalogWriteObjectState.ACKNOWLEDGED
                || state == CatalogWriteObjectState.VERIFIED)) {
                throw new IllegalArgumentException("Durable reservation state and ACK differ");
            }
            if (original.isPresent()) slot.requireRevision(original.orElseThrow());
        }
    }

    /** Host-bound original execution and current owner; all transitions durable before return. */
    public interface Authority {
        Plan plan();
        /** Strictly bounded cursor over the original durable slots, never a provider listing. */
        List<Recorded> recoverPage(UUID after, int maximum) throws IOException;
        CatalogWriteObjectReservation reserve(String uri, long bytes, String sha256) throws IOException;
        void start(CatalogWriteObjectReservation slot) throws IOException;
        void acknowledge(CatalogWriteObjectReservation slot, ExactObjectRevision original) throws IOException;
        ExactObjectRevision acknowledged(CatalogWriteObjectReservation slot) throws IOException;
        CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation slot, ExactObjectRevision original,
                String observedSha256) throws IOException;
    }
}
