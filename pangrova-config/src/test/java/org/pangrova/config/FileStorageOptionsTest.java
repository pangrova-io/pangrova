package org.pangrova.config;

import org.pangrova.config.constants.FileStorageOptions;
import org.pangrova.config.file.FileStorageConfig;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FileStorageOptionsTest {

    @Test
    void productionIdentityAndStorageOptionsHaveNoDefaults() {
        assertThat(FileStorageOptions.STORAGE_BACKEND.hasDefaultValue()).isFalse();
        assertThat(FileStorageOptions.STORAGE_STAGING_ROOT.hasDefaultValue()).isFalse();
        assertThat(FileStorageOptions.CAPABILITY_SECRET_REFERENCE.hasDefaultValue()).isFalse();
        assertThat(FileStorageOptions.S3_BUCKET.hasDefaultValue()).isFalse();
        assertThat(FileStorageOptions.S3_REGION.hasDefaultValue()).isFalse();
        assertThat(FileStorageOptions.S3_SSE.hasDefaultValue()).isFalse();
        assertThat(FileStorageOptions.OSS_BUCKET.hasDefaultValue()).isFalse();
        assertThat(FileStorageOptions.OSS_REGION.hasDefaultValue()).isFalse();
        assertThat(FileStorageOptions.OSS_ENDPOINT.hasDefaultValue()).isFalse();
        assertThat(FileStorageOptions.OSS_SSE.hasDefaultValue()).isFalse();
    }

    @Test
    void boundedTransportAndStorageDefaultsAreTyped() {
        assertThat(FileStorageOptions.S3_PREFIX.defaultValue()).isEqualTo("pangrova/ai-files");
        assertThat(FileStorageOptions.S3_PATH_STYLE_ACCESS.defaultValue()).isFalse();
        assertThat(FileStorageOptions.OSS_PREFIX.defaultValue()).isEqualTo("pangrova/ai-files");
        assertThat(FileStorageOptions.OSS_PATH_STYLE_ACCESS.defaultValue()).isFalse();
        assertThat(FileStorageOptions.OSS_CONNECT_TIMEOUT_MS.defaultValue()).isEqualTo(5_000L);
        assertThat(FileStorageOptions.OSS_READ_TIMEOUT_MS.defaultValue()).isEqualTo(20_000L);
    }
    @Test
    void privateListenerAloneDoesNotMaterializeProviderDefaults() {
        var source = PangrovaConfiguration.fromYaml(Map.of("worker.copy.task-tls-port", "8443"));
        assertThat(FileStorageConfig.from(source)).isEqualTo(FileStorageConfig.unconfigured());
        var partial = PangrovaConfiguration.fromYaml(Map.of("worker.file.storage.s3.region", "us-east-1"));
        assertThat(FileStorageConfig.from(partial).hasStorageSettings()).isTrue();
        assertThat(FileStorageConfig.from(partial).properties()).containsEntry("file.storage.s3.region", "us-east-1");
    }

    @Test
    void storageConfigurationUsesOnlySharedNamespaceAndOwnStagePolicy() {
        var source = PangrovaConfiguration.fromYaml(Map.of(
                "worker.file.storage-backend", "local",
                "worker.file.storage.local.root", "/fixture/root",
                "worker.file.storage-staging-root", "/fixture/staging",
                "worker.file.capability-secret-reference", "env://FILE_FIXTURE_KEY",
                "worker.file.stage-import.max-bytes", "1234567",
                "worker.file.stage-import.allowed-mime-types", "text/plain,application/pdf",
                "worker.ai.file.max-bytes", "123"));
        var storage = FileStorageConfig.from(source);
        assertThat(storage.stagingRoot()).contains("/fixture/staging");
        assertThat(storage.capabilitySecretReference()).contains("env://FILE_FIXTURE_KEY");
        assertThat(storage.stageImportMaxBytes()).isEqualTo(1234567);
        assertThat(storage.stageImportMimeTypes()).containsExactlyInAnyOrder("text/plain", "application/pdf");
        assertThat(storage.providerProperties()).containsEntry("file.storage-backend", "local")
                .containsEntry("file.storage.local.root", "/fixture/root")
                .doesNotContainKeys("file.stage-import.max-bytes", "file.max-bytes");
        assertThat(FileStorageConfig.unconfigured().providerProperties()).isEmpty();
    }

    @Test
    void actualPackagedWorkerDefaultsUseSharedStorageNamespace() throws Exception {
        var values = YamlConfigLoader.loadFromClasspath("worker.yml");
        assertThat(values).containsKey("worker.file.storage-backend")
                .doesNotContainKey("worker.ai.file.storage-backend");
        var storage = FileStorageConfig.from(PangrovaConfiguration.fromYaml(values));
        assertThat(storage.providerProperties()).containsEntry("file.storage-backend", "")
                .containsEntry("file.storage.s3.prefix", "pangrova/ai-files");
        assertThat(storage.hasStorageSettings()).isFalse();
        assertThat(storage.stageImportMaxBytes()).isEqualTo(5L * 1024 * 1024 * 1024);
    }

    @Test
    void formerMixedStorageKeysAreRejectedRatherThanSilentlySelectingAnotherRoot() {
        assertThatThrownBy(() -> FileStorageConfig.from(PangrovaConfiguration.fromYaml(Map.of(
                "worker.ai.file.storage-backend", "local")))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileStorageConfig(Map.of("file.max-bytes", "123")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
