package org.pangrova.worker.task.admission;

import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.net.URI;
import java.util.HashSet;
import java.util.List;

/** Immutable Meta selection for one network task, before Worker-local credentials are attached. */
public record LanceReadBinding(TaskAdmissionSealRequest issued, ByteString approval, long generation,
        ByteString sourceScope, List<String> projection, ByteString evidenceSha256,
        LanceReadObjectReceipt manifest, List<LanceReadObjectReceipt> data) {
    private static final ByteString ZERO = ByteString.copyFrom(new byte[32]);

    public LanceReadBinding {
        projection = List.copyOf(projection);
        data = List.copyOf(data);
        if (!sha256(issued.getCanonicalRequestChecksum()) || approval.isEmpty()
                || generation <= 0 || sourceScope.size() != 32 || sourceScope.equals(ZERO)
                || projection.isEmpty() || projection.size() > 256 || projection.stream().anyMatch(String::isBlank)
                || new HashSet<>(projection).size() != projection.size() || evidenceSha256.size() != 32
                || data.isEmpty() || data.size() > 256) {
            throw denied();
        }
        requireReceipt(manifest, sourceScope, "_pangrova/prepared/", ".manifest");
        var paths = new HashSet<String>();
        for (var file : data) {
            requireReceipt(file, sourceScope, "data/", ".lance");
            if (!paths.add(file.getRelativePath())) throw denied();
        }
    }

    /** Recheck the exact task, approval and namespace before acquiring a physical reader. */
    public ByteString requireIssued(TaskAdmissionSealRequest actual, ByteString actualApproval, String datasetUri) {
        if (!issued.equals(actual) || !approval.equals(actualApproval)) throw denied();
        var uri = URI.create(datasetUri);
        if (!"s3".equals(uri.getScheme()) || uri.getHost() == null || uri.getRawPath().length() < 2
                || uri.getUserInfo() != null || uri.getPort() != -1 || uri.getQuery() != null
                || uri.getFragment() != null || !uri.normalize().equals(uri)) throw denied();
        String prefix = uri.getRawPath().substring(1) + "/";
        requireKey(manifest, prefix);
        for (var file : data) requireKey(file, prefix);
        return issued.getCanonicalRequestChecksum().getDigest();
    }

    private static void requireKey(LanceReadObjectReceipt file, String prefix) {
        if (!file.getRevision().getObjectKey().equals(prefix + file.getRelativePath())) throw denied();
    }

    private static void requireReceipt(LanceReadObjectReceipt receipt, ByteString scope, String prefix, String suffix) {
        var path = receipt.getRelativePath();
        if (!path.startsWith(prefix) || !path.endsWith(suffix) || !receipt.getUnknownFields().asMap().isEmpty()
                || !sha256(receipt.getContentSha256()) || !receipt.getRevision().getScopeSha256().equals(scope)
                || ObjectRevisionCodec.decode(receipt.getRevision()).provider() != StorageType.S3) throw denied();
    }

    private static boolean sha256(Checksum hash) {
        return hash.getAlgorithm() == Checksum.Algorithm.ALGORITHM_SHA256 && hash.getDigest().size() == 32
                && hash.getUnknownFields().asMap().isEmpty();
    }

    private static SecurityException denied() {
        return new SecurityException("Lance read differs from the original admitted task or file version");
    }
}
