package org.pangrova.shuffle.config;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ShuffleServiceConfigTest {

    @Test
    void rejectsRepeatedKeysBeforeBindingAndOmitsSourceValues(@TempDir Path directory) throws Exception {
        Path yaml = directory.resolve("shuffle.yml");
        Files.writeString(yaml, "security:\n  private-key-path: first-private-path\n  private-key-path: second-private-path\n");
        assertThatThrownBy(() -> ShuffleServiceConfig.load(yaml))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Duplicate shuffle configuration key at line 3, column 3")
                .hasNoCause();
    }

    @Test
    void rejectsUnknownSecurityKey() {
        Map<String, Object> root = validConfig();
        root.put("security", Map.of("certificate-chain-path", "/cert",
                "private-key-path", "/key", "root-ca-path", "/ca",
                "capability-secret-path", "/secret", "coordinator-tls-identities",
                List.of("spiffe://pangrova/coordinator"), "capabilty-ttl-seconds", 60));

        assertThatThrownBy(() -> ShuffleServiceConfig.from(root))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown key");
    }

    @Test
    void rejectsStringThatLooksLikeBoolean() {
        Map<String, Object> root = validConfig();
        root.put("object-storage", Map.of("bucket", "shuffle",
                "path-style-access", "ture"));

        assertThatThrownBy(() -> ShuffleServiceConfig.from(root))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must be a boolean");
    }

    @Test
    void parsesTypedSecurityAndCapacityLimits() {
        ShuffleServiceConfig config = ShuffleServiceConfig.from(validConfig());

        assertThat(config.security().coordinatorTlsIdentities())
                .containsExactly("spiffe://pangrova/coordinator");
        assertThat((long) config.limits().maxInflightBytes()).isGreaterThanOrEqualTo(
                3L * config.limits().maxBatchBytes());
        assertThat(config.limits().maxQueuedOperations())
                .isGreaterThanOrEqualTo(config.limits().maxWriteStreams());
    }

    @Test
    void parsesBoundedObjectStorageApiTimeouts() {
        Map<String, Object> root = validConfig();
        root.put("object-storage", Map.of("bucket", "shuffle",
                "api-call-timeout-seconds", 90,
                "api-call-attempt-timeout-seconds", 30));

        ShuffleServiceConfig config = ShuffleServiceConfig.from(root);
        assertThat(config.objectStorage().apiCallTimeout()).hasSeconds(90);
        assertThat(config.objectStorage().apiCallAttemptTimeout()).hasSeconds(30);
    }

    @Test
    void rejectsAttemptTimeoutLongerThanWholeApiCall() {
        Map<String, Object> root = validConfig();
        root.put("object-storage", Map.of("bucket", "shuffle",
                "api-call-timeout-seconds", 30,
                "api-call-attempt-timeout-seconds", 60));

        assertThatThrownBy(() -> ShuffleServiceConfig.from(root))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid object storage API timeouts");
    }

    @Test
    void rejectsFractionalIntegerLimit() {
        Map<String, Object> root = validConfig();
        root.put("limits", Map.of("max-write-streams", 1.5));

        assertThatThrownBy(() -> ShuffleServiceConfig.from(root))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exact 32-bit integer");
    }

    @Test
    void rejectsOverflowingIntegerLimit() {
        Map<String, Object> root = validConfig();
        root.put("limits", Map.of("max-write-streams", 2_147_483_648L));

        assertThatThrownBy(() -> ShuffleServiceConfig.from(root))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exact 32-bit integer");
    }

    @Test
    void requiresExactEnrolledProcessAndBothPositiveRouteTuples() {
        var values = validConfig();
        var meta = meta();
        values.put("meta", meta);
        meta.put("custody-revision", 3_000_000_000L);
        assertThat(ShuffleServiceConfig.from(values).meta().custodyRevision()).isEqualTo(3_000_000_000L);
        for (var key : List.of("custody-epoch", "custody-revision", "custody-authority-epoch", "execution-epoch",
                "execution-revision", "execution-authority-epoch", "enrollment-revision")) {
            for (var invalid : List.of(0, -1, 1.5, "123", java.math.BigInteger.ONE.shiftLeft(63))) {
                meta.put(key, invalid);
                assertThatThrownBy(() -> ShuffleServiceConfig.from(values)).isInstanceOf(IllegalArgumentException.class);
            }
            meta.put(key, 1);
        }
        meta.remove("process-incarnation");
        assertThatThrownBy(() -> ShuffleServiceConfig.from(values))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("process-incarnation");
    }

    private static Map<String, Object> meta() {
        return new java.util.HashMap<>(Map.ofEntries(
                Map.entry("host", "meta"), Map.entry("port", 8443), Map.entry("tls-identity", "meta.internal"),
                Map.entry("cluster-incarnation", "cluster"), Map.entry("group-id", "root"),
                Map.entry("custody-epoch", 1), Map.entry("custody-revision", 2),
                Map.entry("custody-authority-epoch", 1), Map.entry("execution-epoch", 1),
                Map.entry("execution-revision", 2), Map.entry("execution-authority-epoch", 1),
                Map.entry("actor-id", "shuffle"), Map.entry("process-incarnation", "process"),
                Map.entry("enrollment-revision", 4), Map.entry("request-timeout-ms", 5000)));
    }

    private static Map<String, Object> validConfig() {
        return new java.util.HashMap<>(Map.of(
                "server", Map.of("port", 7443, "advertised-host", "shuffle",
                        "tls-identity", "shuffle.internal"),
                "meta", meta(),
                "object-storage", Map.of("bucket", "shuffle"),
                "security", Map.of("certificate-chain-path", "/cert",
                        "private-key-path", "/key", "root-ca-path", "/ca",
                        "capability-secret-path", "/secret",
                        "coordinator-tls-identities",
                        List.of("spiffe://pangrova/coordinator"))));
    }
}
