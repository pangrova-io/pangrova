package org.pangrova.protocol.catalog;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;

/** One exact immutable file allocated before dispatch, independent of the later winning-fragment fingerprint. */
public record IcebergIssuedWrite(byte[] canonicalSeal, SourceCatalogDeployment deployment,
        String tenant, String schema, String table, UUID tableUuid, long baseSnapshot,
        StorageType provider, CatalogObjectMembership.Scope scope, String outputHandleSha256,
        java.util.Optional<IcebergIdentityAppendRoster> identityPartitions)
        implements OriginalSdkWriteIssuance {

    private static final int MAX_TEXT_BYTES = 255;
    private static final int MAX_SEAL_BYTES = 65_536;

    /** Construct from the exact immutable generated task seal, retaining owned canonical bytes. */
    public IcebergIssuedWrite(TaskAdmissionSealRequest seal, SourceCatalogDeployment deployment,
            String tenant, String schema, String table, UUID tableUuid, long baseSnapshot,
            StorageType provider, CatalogObjectMembership.Scope scope, String outputHandleSha256) {
        this(seal.toByteArray(), deployment, tenant, schema, table, tableUuid, baseSnapshot,
                provider, scope, outputHandleSha256);
    }

    /** Old ordinary single-file issuance keeps its canonical bytes and physical path. */
    public IcebergIssuedWrite(byte[] canonicalSeal, SourceCatalogDeployment deployment, String tenant,
            String schema, String table, UUID tableUuid, long baseSnapshot, StorageType provider,
            CatalogObjectMembership.Scope scope, String outputHandleSha256) {
        this(canonicalSeal,deployment,tenant,schema,table,tableUuid,baseSnapshot,provider,scope,
                outputHandleSha256,java.util.Optional.empty());
    }

    /** Install the complete official partition roster before dispatch or any physical PUT. */
    public IcebergIssuedWrite withIdentityPartitions(IcebergIdentityAppendRoster selected) {
        if (identityPartitions.isPresent()) throw new IllegalStateException("Iceberg output roster already frozen");
        return new IcebergIssuedWrite(canonicalSeal,deployment,tenant,schema,table,tableUuid,baseSnapshot,
                provider,scope,outputHandleSha256,java.util.Optional.of(selected));
    }

    public IcebergIssuedWrite {
        if (Objects.requireNonNull(canonicalSeal).length == 0 || canonicalSeal.length > MAX_SEAL_BYTES) {
            throw new IllegalArgumentException("Iceberg issued canonical seal exceeds bounds");
        }
        canonicalSeal = canonicalSeal.clone();
        Objects.requireNonNull(identityPartitions);
        var seal = parseSeal(canonicalSeal);
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        Objects.requireNonNull(deployment);
        Objects.requireNonNull(tableUuid);
        Objects.requireNonNull(scope);
        if (!seal.getAttempt().hasWorkerExecutionIdentity() || baseSnapshot < -1
                || (provider != StorageType.S3 && provider != StorageType.OSS)
                || !Sha256Digests.isSha256Hex(outputHandleSha256)
                || !Sha256Digests.isSha256Hex(scope.namespaceId())) {
            throw new IllegalArgumentException("Incomplete issued Iceberg write identity");
        }
        text(tenant);
        text(schema);
        text(table);
        StorageObjectScope.object(provider == StorageType.S3 ? "s3" : "oss", scope.tableRoot(),
                scope.tableRoot() + "/data/attempt-" + generation(seal) + ".parquet");
    }

    /** Owned original canonical seal bytes. */
    @Override public byte[] canonicalSeal() { return canonicalSeal.clone(); }

    /** Parse a fresh immutable SDK-independent identity from the original owned bytes. */
    public TaskAdmissionSealRequest seal() { return parseSeal(canonicalSeal); }
    public Partition partition() { return Partition.from(seal()); }
    public long deadlineEpochMs() { return seal().getDeadlineEpochMs(); }

    private static TaskAdmissionSealRequest parseSeal(byte[] bytes) {
        try {
            var parsed = TaskAdmissionSealRequest.parseFrom(bytes);
            if (!Arrays.equals(bytes, parsed.toByteArray())) {
                throw new IllegalArgumentException("Iceberg issued seal is not canonical");
            }
            return parsed;
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Malformed Iceberg issued task seal", failure);
        }
    }

    /** Canonical original network request digest, including its unique issued attempt. */
    public String generation() { return generation(seal()); }

    /** One immutable physical URI, never an inferred prefix or a recycled task output filename. */
    public String uri() {
        return identityPartitions.map(roster -> roster.uri(this,roster.tuples().get(0))).orElseGet(this::singleUri);
    }

    @Override public java.util.List<String> uris() {
        return identityPartitions.map(roster -> roster.tuples().stream().map(t -> roster.uri(this,t)).toList())
                .orElseGet(() -> java.util.List.of(singleUri()));
    }

    private String singleUri() { return scope.tableRoot() + "/data/attempt-" + generation() + ".parquet"; }

    @Override public String format() { return "iceberg"; }

    public String executionId() { return seal().getAttempt().getQueryOrJobId(); }

    public String taskId() { return seal().getAttempt().getTaskId(); }

    public String qualifiedTable() { return schema + "." + table; }

    /** Existing Iceberg API, sharing the persisted connector handle proof. */
    public static String originalOutputHandleSha256(byte[] encoded) {
        return OriginalSdkWriteIssuance.originalOutputHandleSha256(encoded);
    }

    /** Projects the exact original execution owner as a catalog-domain comparison. */
    public boolean matchesOriginalOwner(String ownerId, String ownerIncarnation, long fencingToken) {
        var owner = seal().getAttempt().getExecutionOwner();
        return owner.getOwnerId().equals(ownerId) && owner.getOwnerIncarnation().equals(ownerIncarnation)
                && owner.getFencingToken() == fencingToken;
    }

    /** Compares the physical issuance's original canonical bytes, not a newly generated message. */
    public boolean matchesCanonicalSeal(byte[] original) {
        return Arrays.equals(canonicalSeal, original);
    }

    /** V156 physical issuance allocation digest, with every non-secret original storage and table dimension. */
    public String allocationSha256() {
        try {
            var bytes = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(bytes)) {
                // Stable existing V156 allocation domain; the original request and handle digests
                // already bind the exact write operation. Do not change previously issued bytes.
                field(out, "pangrova-iceberg-issued-append-v1");
                byte[] sealed = canonicalSeal;
                out.writeInt(sealed.length);
                out.write(sealed);
                field(out, deployment.catalog());
                field(out, deployment.incarnation());
                out.writeLong(deployment.revision());
                field(out, tenant);
                field(out, schema);
                field(out, table);
                field(out, tableUuid.toString());
                out.writeLong(baseSnapshot);
                field(out, provider.name());
                field(out, scope.namespaceId());
                field(out, scope.tableRoot());
                field(out, outputHandleSha256);
                field(out, singleUri());
                if (identityPartitions.isPresent()) {
                    field(out,"pangrova.iceberg.issued-identity-partitions.v1");
                    out.write(identityPartitions.orElseThrow().encode());
                }
            }
            return Sha256Digests.sha256Hex(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode original Iceberg allocation", impossible);
        }
    }

    private static String generation(TaskAdmissionSealRequest seal) {
        return HexFormat.of().formatHex(seal.getCanonicalRequestChecksum().getDigest().toByteArray());
    }

    private static void field(DataOutputStream out, String value) throws IOException {
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(encoded.length);
        out.write(encoded);
    }

    private static void text(String value) {
        if (value == null || value.isBlank() || value.indexOf(0) >= 0
                || value.getBytes(StandardCharsets.UTF_8).length > MAX_TEXT_BYTES
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException("Invalid original Iceberg allocation text");
        }
    }

    @Override public boolean equals(Object other) {
        if (this == other) return true;
        if (!(other instanceof IcebergIssuedWrite that)) return false;
        return Arrays.equals(canonicalSeal, that.canonicalSeal) && deployment.equals(that.deployment)
                && tenant.equals(that.tenant) && schema.equals(that.schema) && table.equals(that.table)
                && tableUuid.equals(that.tableUuid) && baseSnapshot == that.baseSnapshot
                && provider == that.provider && scope.equals(that.scope) && identityPartitions.equals(that.identityPartitions)
                && Sha256Digests.equalSha256(outputHandleSha256, that.outputHandleSha256);
    }

    @Override public int hashCode() {
        return Objects.hash(Arrays.hashCode(canonicalSeal), deployment, tenant, schema, table, tableUuid,
                baseSnapshot, provider, scope, outputHandleSha256, identityPartitions);
    }
}
