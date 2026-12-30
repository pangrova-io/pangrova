package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Explicit zero-input completion of one original Paimon APPEND allocation, not an SDK data file. */
@Internal
public final class PaimonEmptyAppendReceipt {
    private static final int MAGIC = 0x50504531;
    private static final int MAX_SEAL_BYTES = 65_536;
    private static final int MAX_PREFIX_BYTES = 128;
    private static final int SHA_BYTES = 32;
    private static final int FIXED_APPEND = 1;
    private static final int FIXED_PRIMARY_INSERT = 2;
    private static final int MAX_ENVELOPE_BYTES = MAX_SEAL_BYTES + MAX_PREFIX_BYTES + 128;

    private record Fixed(String seedSha256, int buckets, int slots, PaimonFixedWriteMode mode) {
        Fixed {
            if (!Sha256Digests.isSha256Hex(seedSha256) || buckets <= 0 || slots <= 0
                    || buckets > PaimonFixedIssuedOutputs.MAX_SLOTS / slots || buckets * slots < 2
                    || (mode != PaimonFixedWriteMode.APPEND
                            && mode != PaimonFixedWriteMode.PRIMARY_KEY_INSERT)) {
                throw new IllegalArgumentException("Expected the original fixed APPEND output layout");
            }
        }
    }

    private final ByteString canonicalSeal;
    private final String allocationSha256;
    private final UUID parentRevision;
    private final String dataPrefix;
    private final Optional<Fixed> fixed;

    private PaimonEmptyAppendReceipt(TaskAdmissionSealRequest seal, String allocationSha256, UUID parentRevision,
            String dataPrefix, Optional<Fixed> fixed) {
        canonicalSeal = Objects.requireNonNull(seal).toByteString();
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        if (canonicalSeal.size() > MAX_SEAL_BYTES || !seal.getAttempt().hasWorkerExecutionIdentity()
                || !Sha256Digests.isSha256Hex(allocationSha256) || dataPrefix == null
                || dataPrefix.length() > MAX_PREFIX_BYTES || !dataPrefix.matches("[A-Za-z0-9._-]*pg-[0-9a-f-]{36}-")) {
            throw new IllegalArgumentException("Invalid original Paimon empty APPEND receipt");
        }
        this.allocationSha256 = allocationSha256;
        this.parentRevision = Objects.requireNonNull(parentRevision);
        this.dataPrefix = dataPrefix;
        this.fixed = Objects.requireNonNull(fixed);
    }

    /** Original single-file allocation completed without authoring any provider output. */
    public static PaimonEmptyAppendReceipt issued(PaimonIssuedWrite allocation) {
        return new PaimonEmptyAppendReceipt(allocation.seal(), allocation.allocationSha256(),
                allocation.parentRevision(), allocation.dataPrefix(), Optional.empty());
    }

    /** Original fixed APPEND or primary-key INSERT allocation completed without authoring any output. */
    public static PaimonEmptyAppendReceipt issued(PaimonFixedIssuedOutputs allocation) {
        var original = allocation.original();
        return new PaimonEmptyAppendReceipt(original.seal(), allocation.allocationSha256(),
                original.parentRevision(), original.dataPrefix(), Optional.of(new Fixed(allocation.seedSha256(),
                        allocation.bucketCount(), allocation.slotsPerBucket(), allocation.mode())));
    }

    /** Original canonical attempt retained before the task was dispatched. */
    public TaskAdmissionSealRequest seal() {
        try {
            return TaskAdmissionSealRequest.parseFrom(canonicalSeal);
        } catch (InvalidProtocolBufferException impossible) {
            throw new IllegalStateException("Paimon empty APPEND seal is malformed", impossible);
        }
    }

    public UUID parentRevision() { return parentRevision; }
    public boolean fixed() { return fixed.isPresent(); }

    /** An all-empty election retains every original seal. PPE1 remains byte-identical for a singleton. */
    public static byte[] cohort(java.util.List<byte[]> elected, UUID parent) {
        if (elected.isEmpty() || elected.size() > PaimonAppendWinner.MAX_ELECTED) {
            throw new IllegalArgumentException("Invalid Paimon empty election count");
        }
        var byAllocation = new java.util.TreeMap<String, byte[]>();
        var tasks = new java.util.HashSet<String>();
        var partitions = new java.util.HashSet<OriginalSdkWriteIssuance.Partition>();
        PaimonEmptyAppendReceipt first = null;
        int size = 5;
        for (byte[] original : elected) {
            byte[] bytes = original.clone();
            var empty = decode(bytes);
            var attempt = empty.seal().getAttempt();
            if (!empty.parentRevision.equals(parent) || byAllocation.putIfAbsent(empty.allocationSha256, bytes) != null
                    || !tasks.add(attempt.getTaskId())
                    || !partitions.add(OriginalSdkWriteIssuance.Partition.from(empty.seal()))) {
                throw new IllegalArgumentException("Duplicate or foreign Paimon empty election");
            }
            if (first != null) {
                var prior = first.seal().getAttempt();
                if (!empty.fixed.equals(first.fixed) || !prior.getQueryOrJobId().equals(attempt.getQueryOrJobId())
                        || !prior.getExecutionOwner().equals(attempt.getExecutionOwner())
                        || empty.fixed.filter(value -> value.mode() != PaimonFixedWriteMode.APPEND).isPresent()) {
                    throw new IllegalArgumentException("Paimon empty cohort differs from the original plan");
                }
            }
            first = empty;
            size = Math.addExact(size, 4 + bytes.length);
        }
        if (byAllocation.size() == 1) return byAllocation.firstEntry().getValue();
        // Same bounded byte budget as a single Meta empty receipt; no unbounded seal vector enters Raft.
        if (size > 65_536 + 256) throw new IllegalArgumentException("Paimon empty cohort exceeds its proof budget");
        try {
            var buffer = new ByteArrayOutputStream(size);
            try (var out = new DataOutputStream(buffer)) {
                out.writeInt(0x50504332); // PPC2: ordered complete set of positive original empty acknowledgements.
                out.writeByte(byAllocation.size());
                for (byte[] bytes : byAllocation.values()) {
                    out.writeInt(bytes.length);
                    out.write(bytes);
                }
            }
            return buffer.toByteArray();
        } catch (IOException impossible) {
            throw new java.io.UncheckedIOException(impossible);
        }
    }

    /** Reconstruct only the exact original single-file task against the locked plan. */
    public PaimonIssuedWrite restoreSingle(PaimonStagedObject.Plan plan, String handleSha256) {
        if (fixed.isPresent()) throw new IllegalArgumentException("Expected a single-file original APPEND");
        var allocation = original(plan, handleSha256);
        requireAllocation(allocation);
        return allocation;
    }

    /** Reconstruct the exact original fixed layout, including its sealed seed and bucket slots. */
    public PaimonFixedIssuedOutputs restoreFixed(PaimonStagedObject.Plan plan, String handleSha256) {
        var layout = fixed.orElseThrow(() -> new IllegalArgumentException("Expected a fixed original APPEND"));
        var allocation = new PaimonFixedIssuedOutputs(original(plan, handleSha256), layout.seedSha256(),
                layout.buckets(), layout.slots(), layout.mode());
        requireAllocation(allocation);
        return allocation;
    }

    private PaimonIssuedWrite original(PaimonStagedObject.Plan plan, String handle) {
        if (!parentRevision.equals(plan.parentRevision())) {
            throw new IllegalArgumentException("Empty Paimon APPEND differs from its exact parent revision");
        }
        return new PaimonIssuedWrite(canonicalSeal.toByteArray(), plan.root(), parentRevision,
                plan.parentSnapshot() == 0 ? -1 : plan.parentSnapshot(), handle, dataPrefix);
    }

    private void requireAllocation(OriginalSdkWriteIssuance allocation) {
        if (!Sha256Digests.equalSha256(allocationSha256, allocation.allocationSha256())) {
            throw new IllegalArgumentException("Empty Paimon APPEND differs from its original issued allocation");
        }
    }

    /** Bounded canonical original receipt; existing nonempty and mutation envelope bytes remain unchanged. */
    public byte[] encode() {
        try {
            var bytes = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(bytes)) {
                out.writeInt(MAGIC);
                out.writeInt(canonicalSeal.size());
                canonicalSeal.writeTo(out);
                out.write(HexFormat.of().parseHex(allocationSha256));
                out.writeLong(parentRevision.getMostSignificantBits());
                out.writeLong(parentRevision.getLeastSignificantBits());
                byte[] prefix = dataPrefix.getBytes(StandardCharsets.US_ASCII);
                out.writeInt(prefix.length);
                out.write(prefix);
                if (fixed.isEmpty()) out.writeByte(0);
                else {
                    var layout = fixed.orElseThrow();
                    out.writeByte(layout.mode() == PaimonFixedWriteMode.APPEND
                            ? FIXED_APPEND : FIXED_PRIMARY_INSERT);
                    out.write(HexFormat.of().parseHex(layout.seedSha256()));
                    out.writeInt(layout.buckets());
                    out.writeInt(layout.slots());
                }
            }
            return bytes.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode original Paimon empty APPEND", impossible);
        }
    }

    public static boolean isEnvelope(byte[] bytes) { return SdkWorkerWriteReceipt.isEnvelope(MAGIC, bytes); }

    /** Strict canonical decode of the explicit original zero-output receipt. */
    public static PaimonEmptyAppendReceipt decode(byte[] bytes) {
        if (!isEnvelope(bytes) || bytes.length > MAX_ENVELOPE_BYTES) {
            throw new IllegalArgumentException("Expected bounded original Paimon empty APPEND");
        }
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            input.readInt();
            var seal = TaskAdmissionSealRequest.parseFrom(field(input, MAX_SEAL_BYTES));
            String sha = digest(input);
            var parent = new UUID(input.readLong(), input.readLong());
            var prefix = new String(field(input, MAX_PREFIX_BYTES), StandardCharsets.US_ASCII);
            var layout = switch (input.readUnsignedByte()) {
                case 0 -> Optional.<Fixed>empty();
                case FIXED_APPEND -> Optional.of(readFixed(input, PaimonFixedWriteMode.APPEND));
                case FIXED_PRIMARY_INSERT ->
                    Optional.of(readFixed(input, PaimonFixedWriteMode.PRIMARY_KEY_INSERT));
                default -> throw new IOException("Unknown original Paimon APPEND layout");
            };
            var receipt = new PaimonEmptyAppendReceipt(seal, sha, parent, prefix, layout);
            if (input.read() != -1 || !Arrays.equals(bytes, receipt.encode())) {
                throw new IOException("Noncanonical original Paimon empty APPEND");
            }
            return receipt;
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Malformed original Paimon empty APPEND", invalid);
        }
    }

    private static Fixed readFixed(DataInputStream input, PaimonFixedWriteMode mode) throws IOException {
        return new Fixed(digest(input), input.readInt(), input.readInt(), mode);
    }

    private static String digest(DataInputStream input) throws IOException {
        byte[] value = input.readNBytes(SHA_BYTES);
        if (value.length != SHA_BYTES) throw new IOException("Incomplete original Paimon allocation digest");
        return HexFormat.of().formatHex(value);
    }

    private static byte[] field(DataInputStream input, int max) throws IOException {
        int size = input.readInt();
        if (size <= 0 || size > max) throw new IOException("Original Paimon APPEND field exceeds bound");
        byte[] value = input.readNBytes(size);
        if (value.length != size) throw new IOException("Incomplete original Paimon APPEND field");
        return value;
    }
}
