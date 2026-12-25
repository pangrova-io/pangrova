package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.util.Arrays;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

/** Actual official SDK empty metadata, frozen before its one original physical submission. */
@Internal
public record IcebergInitialSeed(TableIdentity identity, StorageType provider, CatalogObjectMembership.Scope scope,
        String metadataUri, byte[] wire, String sha256) {
    public static final int MAX_BYTES = 4 * 1024 * 1024;

    /** Exact source-issued table-root identity, distinct from the SDK table UUID.
     * The selected Meta receipt remains with the host; this planning value authorizes no I/O.
     */
    @Internal
    public record RootAllocation(UUID rootId, String qualifiedWarehouse) {
        public RootAllocation {
            Objects.requireNonNull(rootId);
            Objects.requireNonNull(qualifiedWarehouse);
            long high = rootId.getMostSignificantBits();
            long low = rootId.getLeastSignificantBits();
            if ((high & 0xffffffffffffff00L) != 0x50414e4754528000L || (high & 0xffL) > 3
                    || (low >>> 62) != 2 || ((high & 3L) == 0 && (low & 0x3fffffffffffffffL) == 0)
                    || qualifiedWarehouse.endsWith("/")) {
                throw new IllegalArgumentException("Invalid original source-issued native table root");
            }
            String scheme = qualifiedWarehouse.startsWith("s3://") ? "s3" : "oss";
            StorageObjectScope.canonical(scheme, qualifiedWarehouse);
        }
        public String tableRoot() { return qualifiedWarehouse + "/pg-" + rootId; }
    }

    public IcebergInitialSeed {
        Objects.requireNonNull(identity);
        Objects.requireNonNull(scope);
        if (!"ICEBERG".equals(identity.format()) || !identity.hasFormatUuid()
                || !UUID.fromString(identity.formatTableUuid()).toString().equals(identity.formatTableUuid())
                || !identity.location().equals(scope.tableRoot())
                || !Sha256Digests.isSha256Hex(identity.schemaFingerprint())
                || !(provider == StorageType.S3 || provider == StorageType.OSS)) {
            throw new IllegalArgumentException("Expected exact empty Iceberg table identity and route");
        }
        StorageObjectScope.object(provider.name().toLowerCase(Locale.ROOT), scope.tableRoot(), metadataUri);
        wire = Objects.requireNonNull(wire).clone();
        if (wire.length == 0 || wire.length > MAX_BYTES
                || !Sha256Digests.equalSha256(sha256, Sha256Digests.sha256Hex(wire))) {
            throw new IllegalArgumentException("Invalid immutable initial Iceberg SDK metadata bytes");
        }
    }

    @Override public byte[] wire() { return wire.clone(); }

    public UUID tableUuid() { return UUID.fromString(identity.formatTableUuid()); }

    /** Verify the original singleton metadata allocation belongs to this exact seed. */
    public void requirePlan(CatalogWriteObjectReservation.Plan plan) {
        if (plan.baseSnapshot() != -1 || !plan.tableUuid().equals(tableUuid())
                || plan.provider() != provider || !plan.scope().equals(scope)) {
            throw new IllegalArgumentException("Initial Iceberg seed differs from its original DDL reservation");
        }
    }

    /** Verify the exact provider revision and bytes before its original terminal publication. */
    public void requireReceipt(CatalogObjectMembership.ExactReceipt receipt) {
        receipt.toMembershipReceipt(scope);
        if (!metadataUri.equals(receipt.uri()) || receipt.revision().provider() != provider
                || receipt.revision().sizeBytes() != wire.length || !sha256.equals(receipt.sha256())) {
            throw new IllegalArgumentException("Initial Iceberg metadata differs from its exact physical receipt");
        }
    }

    @Override public boolean equals(Object other) {
        return other instanceof IcebergInitialSeed seed && identity.equals(seed.identity)
                && provider == seed.provider && scope.equals(seed.scope) && metadataUri.equals(seed.metadataUri)
                && sha256.equals(seed.sha256) && Arrays.equals(wire, seed.wire);
    }

    @Override public int hashCode() {
        return Objects.hash(identity, provider, scope, metadataUri, sha256, Arrays.hashCode(wire));
    }
}
