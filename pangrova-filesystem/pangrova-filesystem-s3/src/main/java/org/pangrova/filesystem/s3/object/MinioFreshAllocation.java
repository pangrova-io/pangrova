package org.pangrova.filesystem.s3.object;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.VersionedObjectNamespace.FreshAllocation;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.List;
import java.util.TreeSet;

import static org.pangrova.filesystem.s3.object.MinioQualificationGrants.*;

/** Physical evidence for the isolated, provisioned MinIO test domain only. Never an AWS witness. */
final class MinioFreshAllocation {
    private MinioFreshAllocation() {}

    static void observe(S3Client sdk, ObjectLocation location, FreshAllocation expected,
            List<ExactObjectRevision> originals, Runnable current) {
        var profile = location.profile();
        S3ClientRoutes.requireRoute(sdk, profile);
        String bucket = profile.bucket();
        String prefix = location.baseKey();
        boolean proof = PROOF_PREFIX.equals(prefix);
        if (!"minio".equals(expected.account())
                || !("s3://" + bucket + "/" + prefix).equals(expected.root())
                || !location.revisionScopeSha256().equals(expected.providerScopeSha256())
                || (!proof && !DATA_PREFIX.equals(prefix))
                || originals.size() != (proof ? 5 : 0)
                || !("minio:user:" + (proof ? PROOF_WRITER : DATA_WRITER)).equals(expected.writer())
                || !("minio:user:" + OBSERVER).equals(expected.observer())
                || !profile.isPathStyleAccess() || !"us-east-1".equals(profile.region())
                || profile.expectedBucketOwner() != null || profile.options().containsKey("sse-type")
                || profile.options().containsKey("sse-kms-key-id") || profile.sessionToken() != null
                || !OBSERVER.equals(profile.accessKeyId())) throw denied();
        URI endpoint = loopback(profile.endpoint());
        var config = sdk.serviceClientConfiguration();
        if (!(config.credentialsProvider() instanceof StaticCredentialsProvider provider)
                || !(provider.resolveCredentials() instanceof AwsBasicCredentials identity)
                || !OBSERVER.equals(identity.accessKeyId())
                || !identity.secretAccessKey().equals(profile.secretAccessKey())) throw denied();
        var timeout = config.overrideConfiguration().apiCallAttemptTimeout()
                .orElseThrow(MinioFreshAllocation::denied);
        try (var iam = new MinioQualificationIam(endpoint, identity, timeout)) {
            controls(sdk, iam, bucket, proof, expected.providerPolicySha256(), current);
            S3FreshAllocation.requireHistory(sdk, bucket, prefix, null, expected, originals, current);
            controls(sdk, iam, bucket, proof, expected.providerPolicySha256(), current);
        }
        current.run();
    }

    static URI loopback(String endpoint) {
        URI origin = URI.create(endpoint);
        if (!("localhost".equals(origin.getHost()) || "127.0.0.1".equals(origin.getHost()))
                || origin.getPort() < 1 || origin.getPort() > 65535
                || !endpoint.equals("https://" + origin.getHost() + ":" + origin.getPort())) {
            throw denied();
        }
        try {
            for (var address : InetAddress.getAllByName(origin.getHost())) {
                if (!address.isLoopbackAddress()) throw denied();
            }
        } catch (UnknownHostException e) {
            throw new SecurityException("Unresolvable isolated MinIO endpoint", e);
        }
        return origin;
    }

    private static void controls(S3Client sdk, MinioQualificationIam iam, String bucket,
            boolean proof, String signedGuard, Runnable current) {
        current.run();
        if (sdk.getBucketVersioning(r -> r.bucket(bucket)).status() != BucketVersioningStatus.ENABLED)
            throw denied();
        S3FreshAllocation.requireAbsent("NoSuchBucketPolicy", () -> sdk.getBucketPolicy(r -> r.bucket(bucket)));
        S3FreshAllocation.requireAbsent("NoSuchLifecycleConfiguration",
                () -> sdk.getBucketLifecycleConfiguration(r -> r.bucket(bucket)));
        S3FreshAllocation.requireAbsent("ReplicationConfigurationNotFoundError",
                () -> sdk.getBucketReplication(r -> r.bucket(bucket)));
        current.run();
        var observer = iam.policy(OBSERVER);
        // Recover the pair from the actual observer grants. The other bucket cannot be chosen by
        // the caller, and the full policy and signed guard must subsequently agree on both names.
        var proofBucket = bucketFor(observer, PROOF_PREFIX);
        var dataBucket = bucketFor(observer, DATA_PREFIX);
        if (!bucket.equals(proof ? proofBucket : dataBucket)
                || !guard(proofBucket, dataBucket, proof).equals(signedGuard)) throw denied();
        for (var entry : policies(proofBucket, dataBucket).entrySet()) {
            String name = entry.getKey();
            iam.requireUser(name);
            requirePolicy(name.equals(OBSERVER) ? observer : iam.policy(name), entry.getValue());
        }
    }

    static String bucketFor(JsonNode observer, String prefix) {
        String suffix = "/" + prefix + "/*";
        String bucket = null;
        for (var statement : observer.path("Statement")) {
            for (var resource : statement.path("Resource")) {
                var value = resource.textValue();
                if (value == null || !value.startsWith(ARN)) throw denied();
                if (value.endsWith(suffix)) {
                    if (bucket != null) throw denied();
                    bucket = value.substring(ARN.length(), value.length() - suffix.length());
                }
            }
        }
        if (bucket == null) throw denied();
        return bucket;
    }

    /** MinIO serializes set members in arbitrary order. No other policy variation is accepted. */
    static void requirePolicy(JsonNode actual, String contract) {
        var copy = actual.deepCopy();
        for (var statement : copy.path("Statement")) {
            for (String field : List.of("Action", "Resource")) {
                if (!statement.has(field)) continue;
                if (!(statement.get(field) instanceof ArrayNode values)) throw denied();
                var strings = new TreeSet<String>();
                for (var value : values) {
                    if (!value.isTextual() || !strings.add(value.textValue())) throw denied();
                }
                values.removeAll();
                strings.forEach(values::add);
            }
        }
        try {
            if (!JsonMapperFactory.reader().readTree(contract).equals(copy)) throw denied();
        } catch (IOException e) {
            throw new SecurityException("Invalid isolated IAM contract", e);
        }
    }

    private static SecurityException denied() {
        return new SecurityException("Physical isolated MinIO allocation differs from its signed contract");
    }
}
