package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Exact pre-dispatch Paimon fixed append output set; bucket layout is owned by the qualified SDK format. */
@Internal
public record PaimonFixedIssuedOutputs(PaimonIssuedWrite original, String seedSha256,
        int bucketCount, int slotsPerBucket, Mode mode) implements OriginalSdkWriteIssuance {
    public static final int MAX_SLOTS = 256;

    /** The exact format-owned insertion mode determines whether this task is the sole bucket writer. */
    public enum Mode { APPEND, PRIMARY_KEY_INSERT, PRIMARY_KEY_DELETE, PRIMARY_KEY_MERGE }

    public record Slot(int bucket, int ordinal, String uri) {}

    public PaimonFixedIssuedOutputs(PaimonIssuedWrite original, String seedSha256, int bucketCount,
            int slotsPerBucket) {
        this(original, seedSha256, bucketCount, slotsPerBucket, Mode.APPEND);
    }

    public PaimonFixedIssuedOutputs {
        Objects.requireNonNull(original);
        Objects.requireNonNull(mode);
        if (!Sha256Digests.isSha256Hex(seedSha256) || bucketCount <= 0 || slotsPerBucket <= 0
                || bucketCount > MAX_SLOTS / slotsPerBucket || bucketCount * slotsPerBucket < 2) {
            throw new IllegalArgumentException("Invalid exact fixed Paimon output set");
        }
        for (int bucket = 0; bucket < bucketCount; bucket++) {
            for (int ordinal = 0; ordinal < slotsPerBucket; ordinal++) {
                var uri = location(original, bucket, ordinal);
                StorageObjectScope.object(URI.create(original.scope().tableRoot()).getScheme(),
                        original.scope().tableRoot(), uri);
            }
        }
    }

    private static String location(PaimonIssuedWrite original, int bucket, int ordinal) {
        return original.scope().tableRoot() + "/bucket-" + bucket + "/" + original.dataPrefix()
                + original.generation() + "-" + ordinal + ".parquet";
    }

    /** Resolves an original SDK bucket slot without any runtime object-name allocation. */
    public Slot slot(int bucket, int ordinal) {
        if (bucket < 0 || bucket >= bucketCount || ordinal < 0 || ordinal >= slotsPerBucket) {
            throw new IllegalArgumentException("Paimon fixed draft lies outside its original output set");
        }
        return new Slot(bucket, ordinal, location(original, bucket, ordinal));
    }

    /** Full immutable inventory, in original bucket/slot order, including unused outputs. */
    public List<Slot> slots() {
        var result = new ArrayList<Slot>();
        for (int bucket = 0; bucket < bucketCount; bucket++) {
            for (int ordinal = 0; ordinal < slotsPerBucket; ordinal++) {
                result.add(slot(bucket, ordinal));
            }
        }
        return List.copyOf(result);
    }

    @Override public String format() { return original.format(); }
    @Override public SourceCatalogDeployment deployment() { return original.deployment(); }
    @Override public String tenant() { return original.tenant(); }
    @Override public String qualifiedTable() { return original.qualifiedTable(); }
    @Override public long baseSnapshot() { return original.baseSnapshot(); }
    @Override public StorageType provider() { return original.provider(); }
    @Override public CatalogObjectMembership.Scope scope() { return original.scope(); }
    @Override public String outputHandleSha256() { return original.outputHandleSha256(); }
    @Override public String uri() { return slot(0, 0).uri(); }
    @Override public List<String> uris() { return slots().stream().map(Slot::uri).toList(); }
    @Override public String executionId() { return original.executionId(); }
    @Override public String taskId() { return original.taskId(); }
    @Override public String generation() { return original.generation(); }
    @Override public boolean matchesOriginalOwner(String ownerId, String ownerIncarnation, long token) {
        return original.matchesOriginalOwner(ownerId, ownerIncarnation, token);
    }
    @Override public boolean matchesCanonicalSeal(byte[] originalSeal) {
        return original.matchesCanonicalSeal(originalSeal);
    }

    public boolean requiresExclusiveWriter() { return mode != Mode.APPEND; }

    @Override public String allocationSha256() {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, switch (mode) {
            case APPEND -> "pangrova-paimon-fixed-output-slots-v1";
            case PRIMARY_KEY_INSERT -> "pangrova-paimon-fixed-primary-key-output-slots-v1";
            case PRIMARY_KEY_DELETE -> "pangrova-paimon-fixed-primary-key-delete-slots-v1";
            case PRIMARY_KEY_MERGE -> "pangrova-paimon-fixed-primary-key-merge-slots-v1";
        });
        Sha256Digests.updateUtf8Frame(digest, original.allocationSha256());
        Sha256Digests.updateUtf8Frame(digest, seedSha256);
        for (var slot : slots()) {
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(slot.bucket()));
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(slot.ordinal()));
            Sha256Digests.updateUtf8Frame(digest, slot.uri());
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }
}
