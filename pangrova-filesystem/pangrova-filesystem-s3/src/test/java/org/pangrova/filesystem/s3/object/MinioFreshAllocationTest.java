package org.pangrova.filesystem.s3.object;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class MinioFreshAllocationTest {
    private static final String PROOF = "proof-bucket";
    private static final String DATA = "data-bucket";

    @Test
    void signedGuardBindsBothBucketsAndTheirDistinctPurpose() {
        var guard = MinioQualificationGrants.guard(PROOF, DATA, true);
        assertThat(guard).isNotEqualTo(MinioQualificationGrants.guard(PROOF, DATA, false))
                .isNotEqualTo(MinioQualificationGrants.guard(PROOF, "other-data", true))
                .isNotEqualTo(MinioQualificationGrants.guard(DATA, PROOF, true));
        assertThatThrownBy(() -> MinioQualificationGrants.policies(DATA, DATA))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void observerRequiresAnEnabledUserWithOnlyItsOwnDirectPolicy() throws IOException {
        var name = MinioQualificationGrants.OBSERVER;
        ObjectNode user = JsonMapperFactory.shared().createObjectNode()
                .put("status", "enabled").put("policyName", name);
        MinioQualificationIam.requireBinding(user, name);
        user.putArray("memberOf");
        MinioQualificationIam.requireBinding(user, name);
        for (var altered : List.of(user.deepCopy().put("status", "disabled"),
                user.deepCopy().put("policyName", name + ",readwrite"),
                user.deepCopy().put("policyName", MinioQualificationGrants.PROOF_WRITER),
                user.deepCopy().put("memberOf", "admin"),
                JsonMapperFactory.reader().readTree("{\"status\":\"enabled\",\"policyName\":\""
                        + name + "\",\"memberOf\":[\"extra\"]}"))) {
            assertThatThrownBy(() -> MinioQualificationIam.requireBinding(altered, name))
                    .isInstanceOf(SecurityException.class);
        }
    }

    @Test
    void onlySetOrderingCanVaryInActualObserverPolicy() throws IOException {
        String expected = MinioQualificationGrants.policies(PROOF, DATA).get(MinioQualificationGrants.OBSERVER);
        JsonNode observed = JsonMapperFactory.reader().readTree(expected);
        assertThat(MinioFreshAllocation.bucketFor(observed, "native-proof")).isEqualTo(PROOF);
        assertThat(MinioFreshAllocation.bucketFor(observed, "warehouse")).isEqualTo(DATA);
        assertThat(expected).doesNotContain("s3:Put", "s3:Delete", "admin:Set", "s3:*");
        var resources = (ArrayNode) observed.at("/Statement/1/Resource");
        resources.add(resources.remove(0));
        MinioFreshAllocation.requirePolicy(observed, expected);
        for (var extra : List.of("s3:PutObject", "s3:DeleteObjectVersion", "s3:GetObject")) {
            JsonNode altered = observed.deepCopy();
            ((ArrayNode) altered.at("/Statement/1/Action")).add(extra);
            assertThatThrownBy(() -> MinioFreshAllocation.requirePolicy(altered, expected))
                    .isInstanceOf(SecurityException.class);
        }
        resources.add("arn:aws:s3:::rogue/warehouse/*");
        assertThatThrownBy(() -> MinioFreshAllocation.bucketFor(observed, "warehouse"))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void emptyXmlIsAnAbsentMarkerOnlyForMinio() {
        assertThat(S3FreshAllocation.hasContinuation("", null)).isFalse();
        assertThat(S3FreshAllocation.hasContinuation("", "123456789012")).isTrue();
        for (String account : new String[] {null, "123456789012"}) {
            assertThat(S3FreshAllocation.hasContinuation(null, account)).isFalse();
            assertThat(S3FreshAllocation.hasContinuation(" ", account)).isTrue();
            assertThat(S3FreshAllocation.hasContinuation("next", account)).isTrue();
        }
    }

    @Test
    void customEndpointsNeverQualifyOutsideExplicitLoopbackTls() {
        assertThat(MinioFreshAllocation.loopback("https://127.0.0.1:19443").getPort()).isEqualTo(19443);
        for (String endpoint : List.of("https://localhost", "https://127.0.0.1:0", "http://localhost:19443",
                "https://localhost:19443/", "https://localhost:19443#unsafe", "https://localhost:19443?query",
                "https://user@localhost:19443", "https://s3.amazonaws.com:443", "https://127.0.0.2:19443")) {
            assertThatThrownBy(() -> MinioFreshAllocation.loopback(endpoint)).isInstanceOf(SecurityException.class);
        }
    }
}
