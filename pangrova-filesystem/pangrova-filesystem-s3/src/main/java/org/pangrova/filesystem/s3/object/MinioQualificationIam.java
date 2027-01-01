package org.pangrova.filesystem.s3.object;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.http.apache5.ProxyConfiguration;
import software.amazon.awssdk.http.auth.aws.signer.AwsV4HttpSigner;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;

/** Bounded, non-redirecting MinIO admin reads with the actual read-only observer's credentials. */
final class MinioQualificationIam implements AutoCloseable {
    private static final int MAX_BYTES = 32 * 1024;
    private static final ObjectReader JSON = JsonMapperFactory.reader()
            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private final SdkHttpClient http;
    private final AwsBasicCredentials observer;
    private final URI origin;
    private final AwsV4HttpSigner signer = AwsV4HttpSigner.create();

    MinioQualificationIam(URI origin, AwsBasicCredentials observer, Duration timeout) {
        this.origin = origin;
        this.observer = observer;
        this.http = Apache5HttpClient.builder().connectionTimeout(timeout)
                .connectionAcquisitionTimeout(timeout).socketTimeout(timeout)
                .proxyConfiguration(ProxyConfiguration.builder().useSystemPropertyValues(false)
                        .useEnvironmentVariableValues(false).build()).build();
    }

    JsonNode policy(String name) {
        // v3 without v=2 returns the installed policy itself, not a timestamp envelope.
        return get("info-canned-policy", "name", name);
    }

    void requireUser(String name) {
        requireBinding(get("user-info", "accessKey", name), name);
    }

    static void requireBinding(JsonNode user, String name) {
        var groups = user.get("memberOf");
        if (!user.isObject() || !"enabled".equals(user.path("status").textValue())
                || !name.equals(user.path("policyName").textValue())
                || (groups != null && (!groups.isArray() || !groups.isEmpty()))) {
            throw new SecurityException("Unexpected MinIO qualification user or policy binding");
        }
    }

    private JsonNode get(String operation, String field, String name) {
        var request = SdkHttpRequest.builder().uri(origin.resolve("/minio/admin/v3/" + operation))
                .method(SdkHttpMethod.GET).putRawQueryParameter(field, name)
                .putHeader("x-amz-content-sha256", Sha256Digests.sha256Hex("")).build();
        var signed = signer.sign(r -> r.identity(observer).request(request)
                .putProperty(AwsV4HttpSigner.SERVICE_SIGNING_NAME, S3Client.SERVICE_NAME)
                .putProperty(AwsV4HttpSigner.REGION_NAME, "us-east-1")
                .putProperty(AwsV4HttpSigner.DOUBLE_URL_ENCODE, false)
                .putProperty(AwsV4HttpSigner.NORMALIZE_PATH, false)
                .putProperty(AwsV4HttpSigner.PAYLOAD_SIGNING_ENABLED, true));
        try {
            var response = http.prepareRequest(HttpExecuteRequest.builder()
                    .request(signed.request()).build()).call();
            try (var in = response.responseBody().orElseThrow(
                    () -> new SecurityException("Missing MinIO IAM response body"))) {
                if (response.httpResponse().statusCode() != 200) {
                    throw new SecurityException("MinIO IAM read rejected for " + operation);
                }
                var bytes = in.readNBytes(MAX_BYTES + 1);
                if (bytes.length == 0 || bytes.length > MAX_BYTES) {
                    throw new SecurityException("Invalid MinIO IAM response size");
                }
                return JSON.readTree(bytes);
            }
        } catch (IOException e) {
            throw new SecurityException("Could not reconcile MinIO IAM " + operation, e);
        }
    }

    @Override
    public void close() {
        http.close();
    }
}
