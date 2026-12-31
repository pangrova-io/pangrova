package org.pangrova.testing.integration.e2e.speculation;

import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

/** Independent, bounded read-back of the exact version and bytes used by the Stage fixture. */
final class StageExactObjectBytes {
    private StageExactObjectBytes() {}

    static void require(S3Client s3, String bucket, String key, String version, byte[] expected) throws IOException {
        assertThat(version).isNotBlank().isNotEqualTo("null");
        try (var response = s3.getObject(builder -> builder.bucket(bucket).key(key).versionId(version))) {
            boolean consumed = false;
            try {
                assertThat(response.response().versionId()).isEqualTo(version);
                assertThat(response.response().contentLength()).isEqualTo((long) expected.length);
                byte[] actual = response.readNBytes(Math.addExact(expected.length, 1));
                assertThat(actual).containsExactly(expected);
                consumed = true;
            } finally {
                if (!consumed) response.abort();
            }
        }
    }
}
