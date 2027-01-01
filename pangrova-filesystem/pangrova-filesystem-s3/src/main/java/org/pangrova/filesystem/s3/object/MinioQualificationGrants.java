package org.pangrova.filesystem.s3.object;

import com.fasterxml.jackson.databind.JsonNode;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The sealed two-bucket IAM contract of an isolated native qualification server. Each principal
 * is a long-term MinIO user whose only attached policy bears its own name. No anonymous access,
 * groups, wildcard actions, STS or bucket administration rights are part of this contract.
 */
@Internal
public final class MinioQualificationGrants {
    static final String OBSERVER = "pvnativeobserve";
    static final String PROOF_WRITER = "pvnativeproofwrite";
    static final String DATA_WRITER = "pvnativedatawrite";
    static final String PROOF_PREFIX = "native-proof";
    static final String DATA_PREFIX = "warehouse";
    static final String ARN = "arn:aws:s3:::";
    private static final List<String> BUCKET_READ = List.of(
            "s3:GetBucketLocation", "s3:GetBucketVersioning", "s3:ListBucket", "s3:ListBucketVersions");
    private static final List<String> OBJECT_READ = List.of("s3:GetObject", "s3:GetObjectVersion");

    private MinioQualificationGrants() {}

    /** Policy documents for the isolated provisioner. The observer only reads their installed copies. */
    public static Map<String, String> policies(String proofBucket, String dataBucket) {
        String proof = arn(proofBucket);
        String data = arn(dataBucket);
        if (proof.equals(data)) throw new IllegalArgumentException("Qualification requires distinct buckets");
        String proofObjects = proof + "/" + PROOF_PREFIX + "/*";
        String dataObjects = data + "/" + DATA_PREFIX + "/*";
        var policies = new TreeMap<String, String>();
        policies.put(PROOF_WRITER, store(proof, proofObjects, true));
        policies.put(DATA_WRITER, store(data, dataObjects, true));
        policies.put("pvnativeproofread", store(proof, proofObjects, false));
        policies.put("pvnativeadminread", store(proof, proofObjects, false));
        policies.put("pvnativedataread", store(data, dataObjects, false));
        var inspect = new ArrayList<>(BUCKET_READ);
        inspect.addAll(List.of("s3:GetBucketPolicy", "s3:GetLifecycleConfiguration",
                "s3:GetReplicationConfiguration", "s3:ListBucketMultipartUploads"));
        policies.put(OBSERVER, policy(List.of(
                allow(inspect, proof, data),
                allow(OBJECT_READ, proofObjects, dataObjects),
                allow(List.of("admin:GetPolicy", "admin:GetUser")))));
        return Collections.unmodifiableMap(policies);
    }

    /** Digest of the full, ordered IAM contract and the root being observed. */
    public static String guard(String proofBucket, String dataBucket, boolean proof) {
        var document = new StringBuilder("PANGROVA-ISOLATED-MINIO-IAM-V1\0");
        document.append(proofBucket).append('\0').append(dataBucket).append('\0')
                .append(proof ? PROOF_PREFIX : DATA_PREFIX).append('\0');
        policies(proofBucket, dataBucket).forEach((user, policy) ->
                document.append(user).append('\0').append(policy).append('\0'));
        return Sha256Digests.sha256Hex(document.toString());
    }

    private static String arn(String bucket) {
        if (!bucket.matches("[a-z0-9][a-z0-9-]{1,61}[a-z0-9]")) {
            throw new IllegalArgumentException("Invalid isolated qualification bucket");
        }
        return ARN + bucket;
    }

    private static String store(String bucket, String objects, boolean writer) {
        var actions = new ArrayList<>(OBJECT_READ);
        if (writer) actions.addAll(List.of(
                "s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"));
        return policy(List.of(allow(BUCKET_READ, bucket), allow(actions, objects)));
    }

    private static JsonNode allow(List<String> actions, String... resources) {
        var statement = JsonMapperFactory.shared().createObjectNode().put("Effect", "Allow");
        var action = statement.putArray("Action");
        actions.stream().sorted().forEach(action::add);
        if (resources.length > 0) {
            var resource = statement.putArray("Resource");
            java.util.Arrays.stream(resources).sorted().forEach(resource::add);
        }
        return statement;
    }

    private static String policy(List<JsonNode> statements) {
        var policy = JsonMapperFactory.shared().createObjectNode().put("Version", "2012-10-17");
        policy.putArray("Statement").addAll(statements);
        return policy.toString();
    }
}
