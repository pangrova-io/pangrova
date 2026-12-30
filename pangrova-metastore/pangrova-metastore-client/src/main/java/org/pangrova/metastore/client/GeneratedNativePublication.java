package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.GeneratedColumnSet;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.UUID;


/** Original INSERT, native receipts and exact provider object, independent of which retained reader owns it. */
@Internal
public record GeneratedNativePublication(GenerationClient.Submission original, String writeQuery, String proposal,
        long sourceHead, String sourceMetadata, String owner, GenerationClient.Publication publication,
        long sourcePublicationRevision, ExactObjectRevision manifest, String manifestSha256) {
    public void verifyLeaf(byte[] bytes, UUID tableId, long snapshot, String target, String definitionsSha256,
            java.util.Optional<GeneratedColumnSet> expectedDefinitions) throws IOException {
        if (expectedDefinitions.isPresent() && !Sha256Digests.sha256Hex(expectedDefinitions.orElseThrow().toByteArray()).equals(definitionsSha256)) throw invalid();
            if (bytes.length != manifest.sizeBytes() || bytes.length > 1024 * 1024
                    || !Sha256Digests.sha256Hex(bytes).equals(manifestSha256)) throw invalid();
            try (var in = new DataInputStream(new java.io.ByteArrayInputStream(bytes))) {
                byte[] magic = "PANGROVA-GENERATED-APPEND-MANIFEST-V17\0".getBytes(StandardCharsets.US_ASCII);
                if (!Arrays.equals(magic, in.readNBytes(magic.length)) || !word(in,128).equals(writeQuery)
                        || !hash(in).equals(proposal) || !uuid(in).equals(tableId) || in.readLong()!=sourceHead
                        || in.readLong()!=snapshot || !hash(in).equals(sourceMetadata)
                        || !hash(in).equals(definitionsSha256)) throw invalid();
                int count = in.readUnsignedShort();
                if (count < 1 || count > 256 || expectedDefinitions.isPresent() && count != expectedDefinitions.orElseThrow().getDefinitionsCount()) throw invalid();
                var seen = new HashSet<String>();
                var jobs = new HashSet<String>();
                for (int n = 0; n < count; n++) {
                    String column = word(in,1024); String job = word(in,1024);
                    String seed = hash(in); String proof = hash(in); String cohort = hash(in);
                    if (!seen.add(column) || !jobs.add(job) || expectedDefinitions.isPresent() && !column.equals(expectedDefinitions.orElseThrow().getDefinitions(n).getTargetColumn())) throw invalid();
                    if (column.equals(target) && (!job.equals(original.job())
                            || !seed.equals(Sha256Digests.sha256Hex(original.canonical()))
                            || !proof.equals(publication.manifest()) || !cohort.equals(publication.reports()))) throw invalid();
                }
                if (!seen.contains(target) || in.read()!=-1) throw invalid();
            }
    }

    static GeneratedNativePublication read(DataInputStream in, GenerationClient.Submission job, long at,
            String tenant,UUID tableId,String target) throws IOException {
        if (!word(in,1024).equals(tenant) || !uuid(in).equals(tableId)
                || !job.executionKind().equals("BUILD") || !job.artifactType().equals("GENERATED_COLUMN_VALUES")) throw invalid();
            long head = in.readLong();
            String write = word(in,128);
            word(in,1024); word(in,1024);
            if (in.readLong()<=0) throw invalid();
            hash(in);
            if (in.readLong()<=0) throw invalid();
            String proposal = hash(in); String metadata = hash(in); String owner = hash(in);
            String nativeManifest = hash(in); String reports = hash(in);
            long sourceAt = in.readLong(); long nativeAt = in.readLong(); long sec=in.readLong(); int nano=in.readInt();
            if (nano<0 || nano>=1_000_000_000 || sourceAt>at || sourceAt<=nativeAt || nativeAt<=0 || head<2
                    || !tenant.equals(job.tenant())
                    || !GeneratedAppendAdmission.slot(write,proposal,target).equals(job.idempotency())) throw invalid();
            StorageType provider = switch (in.readUnsignedByte()) {
                case 1 -> StorageType.S3; case 2 -> StorageType.OSS; default -> throw invalid();
            };
            var ref = new ExactObjectRevision(provider, hash(in), word(in,4096), word(in,4096), in.readLong());
            String digest = hash(in);
            if (in.read()!=-1 || ref.sizeBytes()>1024*1024) throw invalid();
            return new GeneratedNativePublication(job,write,proposal,head,metadata,owner,new GenerationClient.Publication(
                    nativeManifest,reports,Instant.ofEpochSecond(sec,nano),nativeAt),sourceAt,ref,digest);
    }

    static UUID uuid(DataInputStream in) throws IOException { return new UUID(in.readLong(),in.readLong()); }
    static String hash(DataInputStream in) throws IOException {
        byte[] raw=in.readNBytes(32);
        if (raw.length!=32 || Arrays.equals(raw,new byte[32])) throw invalid();
        return HexFormat.of().formatHex(raw);
    }
    static String word(DataInputStream in,int bound) throws IOException {
        int size=in.readUnsignedShort();
        if (size<=0 || size>bound) throw invalid();
        byte[] raw=in.readNBytes(size); String value=new String(raw,StandardCharsets.UTF_8);
        if (raw.length!=size || !Arrays.equals(value.getBytes(StandardCharsets.UTF_8),raw) || value.isBlank()
                || value.codePoints().anyMatch(Character::isISOControl)) throw invalid();
        return value;
    }
    private static IllegalArgumentException invalid() {return new IllegalArgumentException("Invalid original generated native publication");}
}
