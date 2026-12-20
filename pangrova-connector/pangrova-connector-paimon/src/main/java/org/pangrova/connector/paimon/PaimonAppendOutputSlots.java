package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.SchemaValidation;
import org.apache.paimon.schema.TableSchema;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;

/** Immutable private draft targets. The host must durably enroll the entire set before any provider submission. */
final class PaimonAppendOutputSlots {
    private static final int MAX_SLOTS = 256;
    private final PaimonIssuedWrite identity;
    private final int bucketCount;
    private final int slotsPerBucket;
    private final String seedSha256;
    private final PaimonFixedIssuedOutputs fixedOutputs;
    private final List<Slot> slots;

    record Slot(int bucket, int ordinal, String uri) {}

    private PaimonAppendOutputSlots(PaimonIssuedWrite identity, int bucketCount, int slotsPerBucket,
            boolean fixed, String seedSha256, PaimonFixedWriteMode mode) {
        this.identity = identity;
        this.bucketCount = bucketCount;
        this.slotsPerBucket = slotsPerBucket;
        this.seedSha256 = seedSha256;
        fixedOutputs = fixed
                ? new PaimonFixedIssuedOutputs(identity, seedSha256, bucketCount, slotsPerBucket, mode) : null;
        if (bucketCount < 1 || slotsPerBucket < 1 || bucketCount > MAX_SLOTS / slotsPerBucket) {
            throw new IllegalArgumentException("Paimon original append exceeds its preallocated output bound");
        }
        var selected = new ArrayList<Slot>();
        for (int bucket = 0; bucket < bucketCount; bucket++) {
            for (int ordinal = 0; ordinal < slotsPerBucket; ordinal++) {
                var uri = fixed ? fixedOutputs.slot(bucket, ordinal).uri() : identity.uri();
                StorageObjectScope.object(URI.create(identity.scope().tableRoot()).getScheme(),
                        identity.scope().tableRoot(), uri);
                selected.add(new Slot(bucket, ordinal, uri));
            }
        }
        slots = List.copyOf(selected);
    }

    static PaimonAppendOutputSlots single(PaimonIssuedWrite original) {
        return new PaimonAppendOutputSlots(original, 1, 1, false, "", PaimonFixedWriteMode.APPEND);
    }

    /** Fixed unpartitioned ordinary append has all physical output buckets known before dispatch. */
    static PaimonAppendOutputSlots fixed(PaimonIssuedWrite original, PaimonInitialSchema seed, int slotsPerBucket) {
        return fixed(original, seed, slotsPerBucket, "INSERT");
    }

    static PaimonAppendOutputSlots fixed(PaimonIssuedWrite original, PaimonInitialSchema seed, int slotsPerBucket,
            String writeMode) {
        var schema = TableSchema.fromJson(seed.json());
        String schemaPath = new org.apache.paimon.schema.FileSystemSchemaManager(null,
                new Path(original.scope().tableRoot()), "main").toSchemaPath(schema.id()).toString();
        if (!seed.fingerprint().equals(original.root().schemaFingerprint())
                || !seed.objectUri().equals(schemaPath)
                || !seed.json().equals(org.apache.paimon.utils.JsonSerdeUtil.toJson(schema))) {
            throw new IllegalArgumentException("Paimon fixed output targets require the exact original SDK seed");
        }
        SchemaValidation.validateTableSchema(schema);
        var options = new org.apache.paimon.CoreOptions(org.apache.paimon.options.Options.fromMap(schema.options()));
        boolean primaryKey = !schema.primaryKeys().isEmpty();
        if (PaimonManifestClosure.supportsLookupMor(schema)
                && !PaimonFixedPrimaryKeyWriteEffect.managedLookupMor(schema, original.scope().tableRoot())) {
            throw new IllegalArgumentException("LOOKUP writes require the managed S3 SDK declaration");
        }
        if (schema.id() != original.root().schemaId()
                || (primaryKey && !PaimonFixedPrimaryKeyWriteEffect.supportsIssuedInsert(schema))
                || !schema.partitionKeys().isEmpty() || options.bucket() <= 0
                || !"parquet".equals(schema.options().get("file.format"))
                || !PaimonManifestClosure.ordinaryStorage(options)
                || (!primaryKey && !PaimonManifestClosure.ordinaryCompaction(options))
                || !PaimonManifestClosure.ordinarySchema(schema.logicalRowType())
                || !Sha256Digests.equalSha256(PaimonTableIdentity.schemaFingerprint(schema),
                        original.root().schemaFingerprint())) {
            throw new IllegalArgumentException("Expected the exact original ordinary fixed Paimon append schema");
        }
        var mode = switch (writeMode) {
            case "INSERT" -> primaryKey ? PaimonFixedWriteMode.PRIMARY_KEY_INSERT
                    : PaimonFixedWriteMode.APPEND;
            case "DELETE", "MERGE" -> {
                if (!primaryKey || original.baseSnapshot() < 1
                        || !PaimonFixedPrimaryKeyWriteEffect.supportsInsert(schema)) {
                    throw new IllegalArgumentException("Expected existing exact primary-key mutation parent");
                }
                yield "DELETE".equals(writeMode) ? PaimonFixedWriteMode.PRIMARY_KEY_DELETE
                        : PaimonFixedWriteMode.PRIMARY_KEY_MERGE;
            }
            default -> throw new IllegalArgumentException("Unsupported original fixed Paimon operation");
        };
        return new PaimonAppendOutputSlots(original, options.bucket(), slotsPerBucket, true, seed.sha256(), mode);
    }

    PaimonFixedIssuedOutputs fixedOutputs() {
        return java.util.Objects.requireNonNull(fixedOutputs, "Paimon fixed output set");
    }

    PaimonIssuedWrite identity() { return identity; }
    List<Slot> slots() { return slots; }
    int bucketCount() { return bucketCount; }
    boolean primaryKeyWrite() { return fixedOutputs != null && fixedOutputs.requiresExclusiveWriter(); }
    boolean primaryKeyDelete() {
        return fixedOutputs != null && fixedOutputs.mode() == PaimonFixedWriteMode.PRIMARY_KEY_DELETE;
    }
    boolean primaryKeyMerge() {
        return fixedOutputs != null && fixedOutputs.mode() == PaimonFixedWriteMode.PRIMARY_KEY_MERGE;
    }
    PaimonFixedWriteMode mode() {
        return fixedOutputs == null ? PaimonFixedWriteMode.APPEND : fixedOutputs.mode();
    }
    boolean matchesSeed(PaimonInitialSchema seed) {
        return seedSha256.isEmpty() || seedSha256.equals(seed.sha256());
    }

    Slot requireSlot(int bucket, int ordinal) {
        if (bucket < 0 || bucket >= bucketCount || ordinal < 0 || ordinal >= slotsPerBucket) {
            throw new IllegalArgumentException("Paimon SDK output has no preallocated original bucket slot");
        }
        return slots.get(bucket * slotsPerBucket + ordinal);
    }

    int sdkBucket(Path path) {
        if (path.getParent() == null || !path.getName().endsWith(".parquet")
                || !path.getName().startsWith("data-")) return -1;
        String prefix = identity.scope().tableRoot() + "/bucket-";
        String directory = path.getParent().toString();
        if (!directory.startsWith(prefix)) return -1;
        String value = directory.substring(prefix.length());
        try {
            int bucket = Integer.parseInt(value);
            return bucket >= 0 && bucket < bucketCount && Integer.toString(bucket).equals(value) ? bucket : -1;
        } catch (NumberFormatException invalid) {
            return -1;
        }
    }

    /** Fingerprints the full one-time target inventory, including unused slots. */
    String fingerprint() {
        if (fixedOutputs != null) return fixedOutputs.allocationSha256();
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova-paimon-fixed-output-slots-v1");
        Sha256Digests.updateUtf8Frame(digest, identity.allocationSha256());
        Sha256Digests.updateUtf8Frame(digest, seedSha256);
        for (Slot slot : slots) {
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(slot.bucket()));
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(slot.ordinal()));
            Sha256Digests.updateUtf8Frame(digest, slot.uri());
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }
}
