package org.pangrova.connector.api.commit;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.CopyFileCommitClaim;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Computes the canonical, fragment-order-independent identity of a distributed write commit. */
@Experimental
public final class WriteCommitFingerprint {

    private static final String CONTRACT_VERSION = "pangrova-distributed-write-v4";
    private static final String CDC_CONTRACT_VERSION = "pangrova-distributed-write-v5-cdc";
    private static final String CDC_EVENT_TIME_VERSION = "pangrova-distributed-write-v6-cdc-event-time";
    private static final String CDC_WATERMARK_VERSION = "pangrova-distributed-write-v7-cdc-watermark";
    private static final String CDC_PHYSICAL_SOURCE_VERSION = "pangrova-distributed-write-v8-cdc-physical-source";

    private WriteCommitFingerprint() {
    }

    /**
     * Hashes one fenced write intent and its unordered worker fragments.
     *
     * @param intent immutable identity, exact allocation and authenticated deferred authority
     * @param fragments serialized worker commit fragments
     * @return lowercase SHA-256 identity for retry comparison
     */
    public static String compute(
            Intent intent,
            List<byte[]> fragments) {
        if (intent.cdcSource() != null && intent.cdcSource().fence().isPresent()) {
            return HexFormat.of().formatHex(Sha256Digests.sha256().digest(cdcEvidence(intent, fragments)));
        }
        return HexFormat.of().formatHex(writeDigest(intent, fragments));
    }

    /**
     * Bind the exact source projection to the complete write and sorted fragment digests.
     * MetaServer can verify ranges without receiving authorization bytes or staged fragments.
     */
    public static byte[] cdcEvidence(Intent intent, List<byte[]> fragments) {
        if (intent.cdcSource() == null || intent.cdcSource().physicalSource().isEmpty() || intent.copyFile() != null) {
            throw new IllegalArgumentException("Physical CDC source and exclusive publication required");
        }
        try {
            var bytes = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(bytes)) {
                out.write(CdcWriteTranscript.DOMAIN);
                var fence = intent.cdcSource().fence().orElseThrow();
                out.write(writeDigest(intent, fragments));
                out.writeLong(fence.streamEpoch());
                out.writeLong(fence.maintenanceTerm());
                writeSource(out, intent.cdcSource());
            }
            return bytes.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("Unexpected in-memory CDC evidence encoding failure", impossible);
        }
    }

    private static byte[] writeDigest(Intent intent, List<byte[]> fragments) {
        Objects.requireNonNull(intent, "intent must not be null");
        byte[] writeOutputBinding = intent.writeOutputBinding();
        Objects.requireNonNull(writeOutputBinding, "writeOutputBinding must not be null");
        if (writeOutputBinding.length == 0) {
            throw new IllegalArgumentException("writeOutputBinding must not be empty");
        }
        Objects.requireNonNull(fragments, "fragments must not be null");
        List<byte[]> fragmentDigests = fragments.stream()
                .map(fragment -> Sha256Digests.sha256().digest(Objects.requireNonNull(fragment,
                        "fragment must not be null")))
                .sorted(WriteCommitFingerprint::compareUnsigned)
                .toList();
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                CdcSourceCommitIdentity cdcSource = intent.cdcSource();
                writeString(out, contractVersion(cdcSource));
                writeString(out, intent.executionId());
                writeString(out, intent.tenantId());
                writeString(out, intent.catalogName());
                writeString(out, intent.tableName());
                writeString(out, intent.writeMode());
                out.writeLong(intent.baseSnapshotId());
                writeString(out, intent.principal());
                byte[] scope = intent.authorizationReceipt().authorizationScope();
                out.writeInt(scope.length);
                out.write(scope);
                writeDeclaration(out, intent.authorizationReceipt().declaration());
                out.writeInt(writeOutputBinding.length);
                out.write(writeOutputBinding);
                CopyFileCommitClaim copyFile = intent.copyFile();
                out.writeBoolean(copyFile != null);
                if (copyFile != null) {
                    writeString(out, copyFile.fileKey());
                    out.writeLong(copyFile.loadGeneration());
                    writeString(out, copyFile.claimDigest());
                    writeString(out, copyFile.tableUuid());
                }
                writeSource(out, cdcSource);
                out.writeInt(fragmentDigests.size());
                for (byte[] fragmentDigest : fragmentDigests) {
                    out.write(fragmentDigest);
                }
            }
            return Sha256Digests.sha256().digest(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException("Unexpected in-memory fingerprint encoding failure", impossible);
        }
    }

    /** Immutable fingerprint input; this Java aggregate is not an additional transport protocol. */
    public record Intent(String executionId, String tenantId, String catalogName, String tableName,
                         String writeMode, long baseSnapshotId, byte[] writeOutputBinding,
                         String principal, WriteAuthorizationReceipt authorizationReceipt,
                         CopyFileCommitClaim copyFile, CdcSourceCommitIdentity cdcSource) {

        /** Ordinary non-CDC intent. */
        public Intent(String executionId, String tenantId, String catalogName, String tableName,
                      String writeMode, long baseSnapshotId, byte[] writeOutputBinding,
                      String principal, WriteAuthorizationReceipt authorizationReceipt,
                      CopyFileCommitClaim copyFile) {
            this(executionId, tenantId, catalogName, tableName, writeMode, baseSnapshotId,
                    writeOutputBinding, principal, authorizationReceipt, copyFile, null);
        }
        /** Copies the exact allocation and authority content before hashing. */
        public Intent {
            if (principal == null || principal.isBlank()) {
                throw new IllegalArgumentException("Write fingerprint requires the real authenticated principal");
            }
            writeOutputBinding = Objects.requireNonNull(writeOutputBinding, "writeOutputBinding").clone();
            Objects.requireNonNull(authorizationReceipt, "authorizationReceipt");
        }

        @Override
        public byte[] writeOutputBinding() { return writeOutputBinding.clone(); }

    }

    private static void writeSource(DataOutputStream out, CdcSourceCommitIdentity cdcSource) throws IOException {
        if (cdcSource != null) {
            writeString(out, cdcSource.streamId());
            writeString(out, cdcSource.sourceEpoch());
            out.writeInt(cdcSource.ranges().size());
            for (CdcSourceCommitIdentity.OffsetRange range : cdcSource.ranges()) {
                writeString(out, range.topic());
                out.writeInt(range.partition());
                out.writeLong(range.startOffset());
                out.writeLong(range.endOffset());
            }
            boolean observed = cdcSource.physicalSource().isPresent();
            if (observed) {
                var physical = cdcSource.physicalSource().orElseThrow();
                writeString(out, physical.provider());
                writeString(out, physical.incarnation());
                // v8 frames optional sections; v5/v6/v7 keep their original transcript.
                out.writeBoolean(cdcSource.eventTimeEvidence().isPresent());
            }
            if (cdcSource.eventTimeEvidence().isPresent()) {
                writeCdcEventTime(out, cdcSource.eventTimeEvidence().orElseThrow());
            }
            if (observed) {
                out.writeBoolean(cdcSource.watermarkPolicy().isPresent());
            }
            if (cdcSource.watermarkPolicy().isPresent()) {
                writeCdcWatermarkPolicy(out, cdcSource.watermarkPolicy().orElseThrow());
            }
        }
    }

    private static String contractVersion(CdcSourceCommitIdentity source) {
        if (source == null) {
            return CONTRACT_VERSION;
        }
        if (source.physicalSource().isPresent()) {
            return CDC_PHYSICAL_SOURCE_VERSION;
        }
        if (source.watermarkPolicy().isPresent()) {
            return CDC_WATERMARK_VERSION;
        }
        return source.eventTimeEvidence().isPresent() ? CDC_EVENT_TIME_VERSION : CDC_CONTRACT_VERSION;
    }

    private static void writeCdcEventTime(DataOutputStream output, CdcCommitEventTimeEvidence evidence)
            throws IOException {
        writeString(output, evidence.sourceFormat());
        // Evidence membership is exactly the already encoded canonical range list.
        for (var range : evidence.ranges()) {
            output.writeLong(range.consumedRecords());
            output.writeLong(range.controlRecords());
            output.writeLong(range.decodedEnvelopes());
            output.writeLong(range.missingEventTimes());
            output.writeBoolean(range.earliest().isPresent());
            if (range.earliest().isPresent()) {
                writeInstant(output, range.earliest().orElseThrow());
                writeInstant(output, range.latest().orElseThrow());
            }
        }
    }

    private static void writeCdcWatermarkPolicy(DataOutputStream output, CdcWatermarkPolicy policy)
            throws IOException {
        writeString(output, policy.policyId().toString());
        output.writeLong(policy.allowedLateness().getSeconds());
        output.writeInt(policy.allowedLateness().getNano());
        var inventory = policy.inventory();
        writeString(output, inventory.provider());
        writeString(output, inventory.incarnation());
        output.writeInt(inventory.partitions().size());
        for (var extent : inventory.partitions()) {
            writeString(output, extent.topic());
            output.writeInt(extent.partition());
            output.writeLong(extent.beginOffset());
            output.writeLong(extent.endOffset());
        }
    }

    private static void writeInstant(DataOutputStream output, Instant value) throws IOException {
        output.writeLong(value.getEpochSecond());
        output.writeInt(value.getNano());
    }

    private static void writeDeclaration(DataOutputStream output, WriteDeclarationSnapshot declaration)
            throws IOException {
        writeString(output, declaration.table().catalog());
        writeString(output, declaration.table().schema());
        writeString(output, declaration.table().table());
        writeString(output, declaration.schemaSha256());
        writeString(output, declaration.generatedColumnsSha256());
        output.writeBoolean(declaration.hasGeneratedColumns());
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] utf8 = Objects.requireNonNull(value, "fingerprint field must not be null")
                .getBytes(StandardCharsets.UTF_8);
        out.writeInt(utf8.length);
        out.write(utf8);
    }

    private static int compareUnsigned(byte[] left, byte[] right) {
        return java.util.Arrays.compareUnsigned(left, right);
    }
}
