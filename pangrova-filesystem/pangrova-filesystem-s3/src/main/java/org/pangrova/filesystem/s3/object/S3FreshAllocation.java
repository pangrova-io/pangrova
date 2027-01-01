package org.pangrova.filesystem.s3.object;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.VersionedObjectNamespace.FreshAllocation;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;

import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.ObjectOwnership;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Read-only AWS original allocation reconciliation. Custom gateways require their own qualified
 * inspection.
 */
final class S3FreshAllocation {
    private static final Pattern ACCOUNT = Pattern.compile("[0-9]{12}");
    private static final Pattern ROLE = Pattern.compile("[A-Za-z0-9+=,.@_/-]{1,128}");
    private static final Pattern PREFIX = Pattern.compile("[A-Za-z0-9_-][A-Za-z0-9_./-]{0,1022}");
    private static final ObjectReader JSON =
            JsonMapperFactory.reader()
                    .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private S3FreshAllocation() {}

    static void observe(
            S3Client sdk,
            ObjectLocation location,
            FreshAllocation expected,
            List<org.pangrova.common.file.ExactObjectRevision> originals,
            Runnable current) {
        var profile = location.profile();
        S3ClientRoutes.requireRoute(sdk, profile);
        String bucket = profile.bucket();
        String prefix = location.baseKey();
        String account = profile.expectedBucketOwner();
        if (!profile.endpoint().isEmpty()
                || account == null
                || !ACCOUNT.matcher(account).matches()
                || !account.equals(expected.account())
                || !("s3://" + bucket + "/" + prefix).equals(expected.root())
                || !location.revisionScopeSha256().equals(expected.providerScopeSha256())
                || !PREFIX.matcher(prefix).matches()
                || bucket.indexOf('*') >= 0
                || bucket.indexOf('?') >= 0
                || !role(expected.writer(), account)
                || !role(expected.observer(), account)) {
            throw denied();
        }
        current.run();
        requireControls(sdk, bucket, prefix, account, expected, current);
        requireHistory(sdk, bucket, prefix, account, expected, originals, current);
        requireControls(sdk, bucket, prefix, account, expected, current);
        current.run();
    }

    static void requireHistory(
            S3Client sdk,
            String bucket,
            String prefix,
            String account,
            FreshAllocation expected,
            List<org.pangrova.common.file.ExactObjectRevision> originals,
            Runnable current) {
        current.run();
        // Only the proof root can already hold the finite operator/release-signed control
        // originals. All other versions, including an older version of an allowed name, fail.
        if (originals.size() > 16) throw denied();
        var remaining =
                new java.util.HashMap<String, org.pangrova.common.file.ExactObjectRevision>();
        for (var original : originals) {
            if (!original.scopeSha256().equals(expected.providerScopeSha256())
                    || !original.objectKey().startsWith(prefix + "/")
                    || original.sizeBytes() <= 0
                    || !original.matchesLocation(
                            "s3://" + bucket + "/" + original.objectKey(), original.sizeBytes())
                    || remaining.putIfAbsent(original.objectKey(), original) != null)
                throw denied();
        }
        var versions =
                sdk.listObjectVersions(
                        r ->
                                r.bucket(bucket)
                                        .expectedBucketOwner(account)
                                        .prefix(prefix + "/")
                                        .maxKeys(originals.size() + 1));
        if (!Boolean.FALSE.equals(versions.isTruncated())
                || !versions.deleteMarkers().isEmpty()
                || !versions.commonPrefixes().isEmpty()
                || versions.nextKeyMarker() != null
                || hasContinuation(versions.nextVersionIdMarker(), account)
                || !bucket.equals(versions.name())
                || !(prefix + "/").equals(versions.prefix())) throw denied();
        for (var actual : versions.versions()) {
            var original = remaining.remove(actual.key());
            if (original == null
                    || !Boolean.TRUE.equals(actual.isLatest())
                    || actual.size() == null
                    || actual.size() != original.sizeBytes()
                    || !original.versionId().equals(actual.versionId())) throw denied();
        }
        if (!remaining.isEmpty()) throw denied();
        current.run();
        var pending =
                sdk.listMultipartUploads(
                        r ->
                                r.bucket(bucket)
                                        .expectedBucketOwner(account)
                                        .prefix(prefix + "/")
                                        .maxUploads(1));
        if (!Boolean.FALSE.equals(pending.isTruncated())
                || !pending.uploads().isEmpty()
                || !pending.commonPrefixes().isEmpty()
                || hasContinuation(pending.nextKeyMarker(), account)
                || hasContinuation(pending.nextUploadIdMarker(), account)
                || !bucket.equals(pending.bucket())
                || !(prefix + "/").equals(pending.prefix())) throw denied();
        current.run();
    }

    // MinIO always emits these XML fields, even on the last page. Only its empty XML
    // element means absent. AWS must omit each marker, even if IsTruncated is false.
    static boolean hasContinuation(String marker, String awsAccount) {
        return marker != null && (awsAccount != null || !marker.isEmpty());
    }

    private static void requireControls(
            S3Client sdk,
            String bucket,
            String prefix,
            String account,
            FreshAllocation expected,
            Runnable current) {
        current.run();
        if (sdk.getBucketVersioning(r -> r.bucket(bucket).expectedBucketOwner(account)).status()
                != BucketVersioningStatus.ENABLED) throw denied();
        current.run();
        var controls =
                sdk.getBucketOwnershipControls(r -> r.bucket(bucket).expectedBucketOwner(account))
                        .ownershipControls();
        if (controls == null
                || controls.rules().size() != 1
                || controls.rules().get(0).objectOwnership()
                        != ObjectOwnership.BUCKET_OWNER_ENFORCED) throw denied();
        current.run();
        var block =
                sdk.getPublicAccessBlock(r -> r.bucket(bucket).expectedBucketOwner(account))
                        .publicAccessBlockConfiguration();
        if (block == null
                || !Boolean.TRUE.equals(block.blockPublicAcls())
                || !Boolean.TRUE.equals(block.blockPublicPolicy())
                || !Boolean.TRUE.equals(block.ignorePublicAcls())
                || !Boolean.TRUE.equals(block.restrictPublicBuckets())) throw denied();
        current.run();
        // Some service-originated effects (notably lifecycle expiry) do not obey an object-level
        // Deny.
        requireAbsent(
                "NoSuchLifecycleConfiguration",
                () ->
                        sdk.getBucketLifecycleConfiguration(
                                r -> r.bucket(bucket).expectedBucketOwner(account)));
        current.run();
        requireAbsent(
                "ReplicationConfigurationNotFoundError",
                () -> sdk.getBucketReplication(r -> r.bucket(bucket).expectedBucketOwner(account)));
        current.run();
        var raw = sdk.getBucketPolicy(r -> r.bucket(bucket).expectedBucketOwner(account)).policy();
        requirePolicy(
                raw,
                bucket,
                prefix,
                expected.writer(),
                expected.observer(),
                expected.providerPolicySha256());
    }

    static void requireAbsent(String code, Runnable read) {
        try {
            read.run();
        } catch (S3Exception e) {
            if (e.statusCode() == 404
                    && e.awsErrorDetails() != null
                    && code.equals(e.awsErrorDetails().errorCode())) return;
            throw e;
        }
        throw denied();
    }

    static void requirePolicy(
            String raw,
            String bucket,
            String prefix,
            String writer,
            String observer,
            String signedPolicy) {
        if (raw == null
                || raw.isEmpty()
                || raw.length() > 20 * 1024
                || !Sha256Digests.matchesSha256(raw.getBytes(StandardCharsets.UTF_8), signedPolicy))
            throw denied();
        String arn = "arn:aws:s3:::" + bucket;
        var statements =
                List.of(
                        Map.of(
                                "Effect",
                                "Deny",
                                "Principal",
                                "*",
                                "NotAction",
                                List.of("s3:Get*", "s3:List*"),
                                "Resource",
                                arn),
                        Map.of(
                                "Effect",
                                "Deny",
                                "Principal",
                                "*",
                                "NotAction",
                                List.of("s3:Get*", "s3:List*"),
                                "Resource",
                                arn + "/" + prefix + "/*",
                                "Condition",
                                Map.of("ArnNotEquals", Map.of("aws:PrincipalArn", writer))),
                        // Successful authenticated version/MPU enumeration itself proves this
                        // session is
                        // the independently named observer, not an untested local profile or the
                        // writer.
                        Map.of(
                                "Effect",
                                "Deny",
                                "Principal",
                                "*",
                                "Action",
                                List.of("s3:ListBucketVersions", "s3:ListBucketMultipartUploads"),
                                "Resource",
                                arn,
                                "Condition",
                                Map.of("ArnNotEquals", Map.of("aws:PrincipalArn", observer))));
        try {
            JsonNode actual = JSON.readTree(raw);
            JsonNode contract =
                    JsonMapperFactory.shared()
                            .valueToTree(Map.of("Version", "2012-10-17", "Statement", statements));
            if (!contract.equals(actual)) throw denied();
        } catch (IOException e) {
            throw new SecurityException("Invalid original allocation policy", e);
        }
    }

    private static boolean role(String arn, String account) {
        String start = "arn:aws:iam::" + account + ":role/";
        if (!arn.startsWith(start)) return false;
        String name = arn.substring(start.length());
        return ROLE.matcher(name).matches()
                && !name.startsWith("/")
                && !name.endsWith("/")
                && !name.contains("//");
    }

    private static SecurityException denied() {
        return new SecurityException(
                "Actual AWS namespace is not the signed fresh exclusive allocation");
    }
}
