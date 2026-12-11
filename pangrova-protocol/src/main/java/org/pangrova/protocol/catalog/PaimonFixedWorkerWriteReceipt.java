package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/** One complete original fixed append attempt: exact originating ACK per used slot and SDK messages per bucket. */
@Internal
public final class PaimonFixedWorkerWriteReceipt {
    private static final int MAGIC = 0x50504631; // PPF1: ordinary append unchanged
    private static final int PRIMARY_KEY_MAGIC = 0x50504b31; // PPK1: one original PK writer
    private static final int PRIMARY_KEY_DELETE_MAGIC = 0x50504431; // PPD1: original primary-key DELETE
    private static final int PRIMARY_KEY_MERGE_MAGIC = 0x50504d31; // PPM1: original primary-key MERGE
    private static final int MAX_SEAL_BYTES = 65536;
    private static final int MAX_URI_BYTES = 8192;
    private static final int MAX_REVISION_BYTES = 16384;
    private static final int MAX_MESSAGE_BYTES = 1024 * 1024;
    private static final int MAX_ENVELOPE_BYTES = 16 * 1024 * 1024;

    public record Output(int ordinal, CatalogObjectMembership.ExactReceipt object) {
        public Output {
            if (ordinal < 0) throw new IllegalArgumentException("Invalid original output ordinal");
            Objects.requireNonNull(object);
        }
    }

    /** Actual pinned SDK logical result of the new records, separate from input and physical row counts. */
    public record PrimaryKeyEffect(long priorMaxSequence, long inputRows, long physicalRows,
            long logicalRows, String logicalSha256) {
        public PrimaryKeyEffect {
            if (priorMaxSequence < -1 || inputRows <= 0 || physicalRows <= 0 || logicalRows <= 0
                    || logicalRows > physicalRows || physicalRows > inputRows
                    || !Sha256Digests.isSha256Hex(logicalSha256)) {
                throw new IllegalArgumentException("Invalid original primary-key logical effect");
            }
        }
    }

    public record Bucket(int bucket, List<Output> outputs, byte[] sdkMessage, PrimaryKeyEffect primaryKeyEffect) {
        public Bucket(int bucket, List<Output> outputs, byte[] sdkMessage) {
            this(bucket, outputs, sdkMessage, null);
        }

        public Bucket {
            outputs = List.copyOf(outputs);
            sdkMessage = sdkMessage.clone();
            if (bucket < 0 || outputs.isEmpty() || outputs.size() > PaimonFixedIssuedOutputs.MAX_SLOTS
                    || sdkMessage.length == 0 || sdkMessage.length > MAX_MESSAGE_BYTES) {
                throw new IllegalArgumentException("Invalid fixed Paimon Worker bucket result");
            }
        }

        @Override public byte[] sdkMessage() { return sdkMessage.clone(); }
    }

    private final byte[] seal;
    private final String allocationSha256;
    private final String dataPrefix;
    private final String seedSha256;
    private final int buckets;
    private final int slots;
    private final PaimonFixedIssuedOutputs.Mode mode;
    private final List<Bucket> results;

    private PaimonFixedWorkerWriteReceipt(byte[] seal, String allocationSha256, String dataPrefix,
            String seedSha256, int buckets, int slots, PaimonFixedIssuedOutputs.Mode mode, List<Bucket> results) {
        this.seal = seal.clone();
        this.allocationSha256 = allocationSha256;
        this.dataPrefix = dataPrefix;
        this.seedSha256 = seedSha256;
        this.buckets = buckets;
        this.slots = slots;
        this.mode = Objects.requireNonNull(mode);
        this.results = List.copyOf(results);
        var attempt = seal();
        CanonicalTaskAdmissionSeals.validate(attempt, attempt.getAttempt().getTaskId());
        if (!Arrays.equals(this.seal, attempt.toByteArray()) || seal.length > MAX_SEAL_BYTES
                || !attempt.getAttempt().hasWorkerExecutionIdentity()
                || !Sha256Digests.isSha256Hex(allocationSha256) || !Sha256Digests.isSha256Hex(seedSha256)
                || dataPrefix == null || dataPrefix.length() > 128 || buckets <= 0 || slots <= 0
                || buckets > PaimonFixedIssuedOutputs.MAX_SLOTS / slots || buckets * slots < 2
                || (results.isEmpty() && !mutationMode(mode))
                || results.size() > buckets) {
            throw new IllegalArgumentException("Incomplete original fixed Paimon Worker receipt");
        }
        requireCanonicalOrder();
    }

    private void requireCanonicalOrder() {
        int priorBucket = -1;
        var uris = new HashSet<String>();
        for (var result : results) {
            if (result.bucket() <= priorBucket || result.bucket() >= buckets || result.outputs().size() > slots
                    || (mode != PaimonFixedIssuedOutputs.Mode.APPEND) != (result.primaryKeyEffect() != null)
                    || (mode == PaimonFixedIssuedOutputs.Mode.PRIMARY_KEY_DELETE
                        && result.primaryKeyEffect().inputRows() != result.primaryKeyEffect().logicalRows())) {
                throw new IllegalArgumentException("Fixed Paimon Worker bucket order or bound differs");
            }
            priorBucket = result.bucket();
            for (int i = 0; i < result.outputs().size(); i++) {
                var output = result.outputs().get(i);
                if (output.ordinal() != i || !uris.add(output.object().uri())) {
                    throw new IllegalArgumentException("Fixed Paimon Worker output inventory is not canonical");
                }
            }
        }
    }

    /** Builds the complete actual SDK Worker receipt for its exact original set. */
    public static PaimonFixedWorkerWriteReceipt issued(PaimonFixedIssuedOutputs allocation, List<Bucket> results) {
        var original = allocation.original();
        var receipt = new PaimonFixedWorkerWriteReceipt(original.canonicalSeal(), allocation.allocationSha256(),
                original.dataPrefix(), allocation.seedSha256(), allocation.bucketCount(), allocation.slotsPerBucket(),
                allocation.mode(), results);
        receipt.requireAllocation(allocation);
        return receipt;
    }

    /** Returns the original canonical task identity. */
    public TaskAdmissionSealRequest seal() {
        try {
            return TaskAdmissionSealRequest.parseFrom(seal);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Invalid fixed Paimon original seal", malformed);
        }
    }

    public String allocationSha256() { return allocationSha256; }
    public String seedSha256() { return seedSha256; }
    public List<Bucket> results() { return results; }
    public PaimonFixedIssuedOutputs.Mode mode() { return mode; }
    public boolean emptyDelete() {
        return mode == PaimonFixedIssuedOutputs.Mode.PRIMARY_KEY_DELETE && results.isEmpty();
    }
    public boolean emptyMutation() { return mutationMode(mode) && results.isEmpty(); }
    private static boolean mutationMode(PaimonFixedIssuedOutputs.Mode mode) {
        return mode == PaimonFixedIssuedOutputs.Mode.PRIMARY_KEY_DELETE
                || mode == PaimonFixedIssuedOutputs.Mode.PRIMARY_KEY_MERGE;
    }

    /** Reconstructs the immutable original allocation from the locked plan and handle. */
    public PaimonFixedIssuedOutputs restoreAllocation(PaimonStagedObject.Plan plan, String handleSha256) {
        var original = new PaimonIssuedWrite(seal, plan.root(), plan.parentRevision(),
                plan.parentSnapshot() == 0 ? -1 : plan.parentSnapshot(), handleSha256, dataPrefix);
        var allocation = new PaimonFixedIssuedOutputs(original, seedSha256, buckets, slots, mode);
        requireAllocation(allocation);
        return allocation;
    }

    /** Checks every originating ACK against its immutable pre-issued slot. */
    public void requireAllocation(PaimonFixedIssuedOutputs allocation) {
        if (!allocation.matchesCanonicalSeal(seal)
                || !Sha256Digests.equalSha256(allocation.allocationSha256(), allocationSha256)
                || !allocation.seedSha256().equals(seedSha256) || allocation.bucketCount() != buckets
                || allocation.slotsPerBucket() != slots || allocation.mode() != mode) {
            throw new IllegalArgumentException("Fixed Paimon receipt differs from original task output set");
        }
        for (var result : results) {
            for (var output : result.outputs()) {
                var member = output.object();
                member.toMembershipReceipt(allocation.scope());
                if (member.revision().provider() != allocation.provider()
                        || !member.uri().equals(allocation.slot(result.bucket(), output.ordinal()).uri())) {
                    throw new IllegalArgumentException("Fixed Paimon receipt differs from its original physical slot");
                }
            }
        }
    }

    /** Encodes the bounded canonical opaque receipt. */
    public byte[] encode() {
        try {
            var bytes = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(bytes)) {
                out.writeInt(switch (mode) {
                    case APPEND -> MAGIC;
                    case PRIMARY_KEY_INSERT -> PRIMARY_KEY_MAGIC;
                    case PRIMARY_KEY_DELETE -> PRIMARY_KEY_DELETE_MAGIC;
                    case PRIMARY_KEY_MERGE -> PRIMARY_KEY_MERGE_MAGIC;
                });
                field(out, seal, MAX_SEAL_BYTES);
                text(out, allocationSha256, 64);
                text(out, seedSha256, 64);
                text(out, dataPrefix, 128);
                out.writeInt(buckets);
                out.writeInt(slots);
                out.writeInt(results.size());
                for (var bucket : results) {
                    writeBucket(out, bucket, mode);
                    if (bytes.size() > MAX_ENVELOPE_BYTES) {
                        throw new IOException("Fixed Paimon receipt exceeds aggregate bound");
                    }
                }
            }
            return bytes.toByteArray();
        } catch (IOException failure) {
            throw new IllegalArgumentException("Cannot encode fixed Paimon Worker receipt", failure);
        }
    }

    private static void writeBucket(DataOutputStream out, Bucket bucket, PaimonFixedIssuedOutputs.Mode mode)
            throws IOException {
        out.writeInt(bucket.bucket());
        out.writeInt(bucket.outputs().size());
        for (var output : bucket.outputs()) {
            var receipt = output.object();
            out.writeInt(output.ordinal());
            text(out, receipt.uri(), MAX_URI_BYTES);
            field(out, ObjectRevisionCodec.encode(receipt.revision()).toByteArray(), MAX_REVISION_BYTES);
            text(out, receipt.sha256(), 64);
        }
        field(out, bucket.sdkMessage(), MAX_MESSAGE_BYTES);
        if (mode != PaimonFixedIssuedOutputs.Mode.APPEND) {
            var effect = bucket.primaryKeyEffect();
            out.writeLong(effect.priorMaxSequence());
            out.writeLong(effect.inputRows());
            out.writeLong(effect.physicalRows());
            out.writeLong(effect.logicalRows());
            text(out, effect.logicalSha256(), 64);
        }
    }

    /** Recognizes a fixed ordinary write receipt without changing its mode semantics. */
    public static boolean isEnvelope(byte[] bytes) {
        return SdkWorkerWriteReceipt.isEnvelope(MAGIC, bytes)
                || SdkWorkerWriteReceipt.isEnvelope(PRIMARY_KEY_MAGIC, bytes)
                || SdkWorkerWriteReceipt.isEnvelope(PRIMARY_KEY_DELETE_MAGIC, bytes)
                || SdkWorkerWriteReceipt.isEnvelope(PRIMARY_KEY_MERGE_MAGIC, bytes);
    }

    /** Decodes the exact canonical complete receipt without a legacy fallback. */
    public static PaimonFixedWorkerWriteReceipt decode(byte[] bytes) {
        if (!isEnvelope(bytes) || bytes.length > MAX_ENVELOPE_BYTES) {
            throw new IllegalArgumentException("Not a bounded fixed Paimon Worker receipt");
        }
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            var mode = switch (in.readInt()) {
                case MAGIC -> PaimonFixedIssuedOutputs.Mode.APPEND;
                case PRIMARY_KEY_MAGIC -> PaimonFixedIssuedOutputs.Mode.PRIMARY_KEY_INSERT;
                case PRIMARY_KEY_DELETE_MAGIC -> PaimonFixedIssuedOutputs.Mode.PRIMARY_KEY_DELETE;
                case PRIMARY_KEY_MERGE_MAGIC -> PaimonFixedIssuedOutputs.Mode.PRIMARY_KEY_MERGE;
                default -> throw new IOException("Invalid original fixed Paimon receipt mode");
            };
            byte[] seal = field(in, MAX_SEAL_BYTES);
            String digest = text(in, 64);
            String schema = text(in, 64);
            String prefix = text(in, 128);
            int buckets = in.readInt();
            int slots = in.readInt();
            int count = in.readInt();
            if (count != 0 || !mutationMode(mode)) {
                count = boundedCount(count);
            }
            var results = new ArrayList<Bucket>(count);
            for (int i = 0; i < count; i++) results.add(readBucket(in, mode));
            var result = new PaimonFixedWorkerWriteReceipt(seal, digest, prefix, schema, buckets, slots, mode,
                    results);
            if (in.read() != -1 || !Arrays.equals(bytes, result.encode())) {
                throw new IOException("Fixed Paimon Worker receipt is not canonical");
            }
            return result;
        } catch (IOException failure) {
            throw new IllegalArgumentException("Malformed fixed Paimon Worker receipt", failure);
        }
    }

    private static Bucket readBucket(DataInputStream in, PaimonFixedIssuedOutputs.Mode mode) throws IOException {
        int bucket = in.readInt();
        int count = boundedCount(in.readInt());
        var outputs = new ArrayList<Output>(count);
        for (int i = 0; i < count; i++) {
            int ordinal = in.readInt();
            String uri = text(in, MAX_URI_BYTES);
            var revision = ObjectRevisionCodec.decode(ExactObjectRevisionRef.parseFrom(field(in, MAX_REVISION_BYTES)));
            outputs.add(new Output(ordinal, new CatalogObjectMembership.ExactReceipt(uri, revision, text(in, 64))));
        }
        var message = field(in, MAX_MESSAGE_BYTES);
        var effect = mode != PaimonFixedIssuedOutputs.Mode.APPEND
                ? new PrimaryKeyEffect(in.readLong(), in.readLong(), in.readLong(), in.readLong(), text(in, 64))
                : null;
        return new Bucket(bucket, outputs, message, effect);
    }

    private static int boundedCount(int count) throws IOException {
        if (count <= 0 || count > PaimonFixedIssuedOutputs.MAX_SLOTS) throw new IOException("Invalid output count");
        return count;
    }

    private static void text(DataOutputStream out, String text, int maximum) throws IOException {
        field(out, text.getBytes(StandardCharsets.UTF_8), maximum);
    }

    private static String text(DataInputStream in, int maximum) throws IOException {
        return new String(field(in, maximum), StandardCharsets.UTF_8);
    }

    private static void field(DataOutputStream out, byte[] bytes, int maximum) throws IOException {
        if (bytes.length == 0 || bytes.length > maximum) throw new IOException("Invalid fixed receipt field size");
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static byte[] field(DataInputStream in, int maximum) throws IOException {
        int length = in.readInt();
        if (length <= 0 || length > maximum || length > in.available()) throw new IOException("Invalid field size");
        return in.readNBytes(length);
    }
}
