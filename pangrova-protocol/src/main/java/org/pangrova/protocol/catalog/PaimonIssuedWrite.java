package org.pangrova.protocol.catalog;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** One pre-issued ordinary Paimon Parquet output, rooted at its original exact catalog parent. */
@Internal
public record PaimonIssuedWrite(byte[] canonicalSeal, PaimonRetainedPublication.Root root,
        UUID parentRevision, long baseSnapshot, String outputHandleSha256, String dataPrefix)
        implements OriginalSdkWriteIssuance {
    private static final int MAX_SEAL_BYTES = 65_536;
    private static final int MAX_PREFIX_BYTES = 128;
    private static final int UUID_TEXT_LENGTH = 36;

    public PaimonIssuedWrite(TaskAdmissionSealRequest seal, PaimonRetainedPublication.Root root,
            UUID parentRevision, long baseSnapshot, String outputHandleSha256, String dataPrefix) {
        this(seal.toByteArray(), root, parentRevision, baseSnapshot, outputHandleSha256, dataPrefix);
    }

    public PaimonIssuedWrite {
        if (Objects.requireNonNull(canonicalSeal).length == 0 || canonicalSeal.length > MAX_SEAL_BYTES) {
            throw new IllegalArgumentException("Paimon original seal exceeds its bound");
        }
        canonicalSeal = canonicalSeal.clone();
        var seal = parse(canonicalSeal);
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        Objects.requireNonNull(root);
        Objects.requireNonNull(parentRevision);
        if (baseSnapshot < -1 || baseSnapshot == 0 || baseSnapshot == Long.MAX_VALUE
                || !seal.getAttempt().hasWorkerExecutionIdentity()
                || !Sha256Digests.isSha256Hex(outputHandleSha256)
                || !Sha256Digests.isSha256Hex(root.scope().namespaceId())
                || !Sha256Digests.isSha256Hex(root.schemaFingerprint())
                || dataPrefix == null || dataPrefix.getBytes(StandardCharsets.UTF_8).length > MAX_PREFIX_BYTES
                || !dataPrefix.matches("[A-Za-z0-9._-]*pg-[0-9a-f-]{36}-")) {
            throw new IllegalArgumentException("Incomplete ordinary Paimon issued object identity");
        }
        String uuid = dataPrefix.substring(dataPrefix.length() - UUID_TEXT_LENGTH - 1, dataPrefix.length() - 1);
        if (!UUID.fromString(uuid).toString().equals(uuid)) {
            throw new IllegalArgumentException("Noncanonical original Paimon allocation prefix");
        }
        var provider = URI.create(root.scope().tableRoot()).getScheme();
        StorageObjectScope.object(provider, root.scope().tableRoot(),
                root.scope().tableRoot() + "/bucket-0/" + dataPrefix + generation(seal) + ".parquet");
    }

    private static TaskAdmissionSealRequest parse(byte[] bytes) {
        try {
            var seal = TaskAdmissionSealRequest.parseFrom(bytes);
            if (!Arrays.equals(bytes, seal.toByteArray())) {
                throw new IllegalArgumentException("Paimon issued seal is not canonical");
            }
            return seal;
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed Paimon issued task seal", malformed);
        }
    }

    @Override public byte[] canonicalSeal() { return canonicalSeal.clone(); }
    public TaskAdmissionSealRequest seal() { return parse(canonicalSeal); }
    public Partition partition() { return Partition.from(seal()); }

    @Override public String format() { return "paimon"; }
    @Override public SourceCatalogDeployment deployment() { return root.deployment(); }
    @Override public String tenant() { return root.tenant(); }
    @Override public String qualifiedTable() { return root.schema() + "." + root.table(); }
    @Override public StorageType provider() {
        return switch (URI.create(root.scope().tableRoot()).getScheme()) {
            case "s3" -> StorageType.S3;
            case "oss" -> StorageType.OSS;
            default -> throw new IllegalArgumentException("Expected an exact object-store Paimon table");
        };
    }
    @Override public CatalogObjectMembership.Scope scope() { return root.scope(); }
    @Override public String uri() { return root.scope().tableRoot() + "/bucket-0/" + dataPrefix + generation() + ".parquet"; }
    @Override public String executionId() { return seal().getAttempt().getQueryOrJobId(); }
    @Override public String taskId() { return seal().getAttempt().getTaskId(); }
    public String originalOwnerId() { return seal().getAttempt().getExecutionOwner().getOwnerId(); }
    public String attemptSha256() { return Sha256Digests.sha256Hex(seal().getAttempt().toByteArray()); }
    public long deadlineEpochMs() { return seal().getDeadlineEpochMs(); }
    @Override public String generation() { return generation(seal()); }

    private static String generation(TaskAdmissionSealRequest seal) {
        return HexFormat.of().formatHex(seal.getCanonicalRequestChecksum().getDigest().toByteArray());
    }

    @Override public boolean matchesOriginalOwner(String ownerId, String ownerIncarnation, long fencingToken) {
        var original = seal().getAttempt().getExecutionOwner();
        return original.getOwnerId().equals(ownerId) && original.getOwnerIncarnation().equals(ownerIncarnation)
                && original.getFencingToken() == fencingToken;
    }

    @Override public boolean matchesCanonicalSeal(byte[] original) { return Arrays.equals(canonicalSeal, original); }

    /** Paimon-specific exact allocation domain; the original schema/parent and immutable object URI are bound. */
    @Override public String allocationSha256() {
        try {
            var bytes = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(bytes)) {
                field(out, "pangrova-paimon-issued-append-v1");
                byte[] sealed = canonicalSeal;
                out.writeInt(sealed.length);
                out.write(sealed);
                field(out, deployment().catalog());
                field(out, deployment().incarnation());
                out.writeLong(deployment().revision());
                field(out, tenant());
                field(out, root.tableUuid().toString());
                field(out, root.branch());
                field(out, root.schema());
                field(out, root.table());
                out.writeLong(root.schemaId());
                field(out, root.schemaFingerprint());
                field(out, parentRevision.toString());
                out.writeLong(baseSnapshot);
                field(out, provider().name());
                field(out, scope().namespaceId());
                field(out, scope().tableRoot());
                field(out, outputHandleSha256);
                field(out, uri());
            }
            return Sha256Digests.sha256Hex(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode original Paimon allocation", impossible);
        }
    }

    private static void field(DataOutputStream out, String value) throws IOException {
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(encoded.length);
        out.write(encoded);
    }

    @Override public boolean equals(Object other) {
        if (this == other) return true;
        if (!(other instanceof PaimonIssuedWrite that)) return false;
        return Arrays.equals(canonicalSeal, that.canonicalSeal) && root.equals(that.root)
                && parentRevision.equals(that.parentRevision) && baseSnapshot == that.baseSnapshot
                && Sha256Digests.equalSha256(outputHandleSha256, that.outputHandleSha256)
                && dataPrefix.equals(that.dataPrefix);
    }

    @Override public int hashCode() {
        return Objects.hash(Arrays.hashCode(canonicalSeal), root, parentRevision, baseSnapshot,
                outputHandleSha256, dataPrefix);
    }
}
