package org.pangrova.ai.config;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.model.AiModelDescriptor;
import org.pangrova.common.api.annotation.Experimental;

import java.net.URL;
import java.net.URLClassLoader;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AiConfigClasspathTest {

    @Test
    void configParsesWithoutControlPlaneWorkerOrProviderImplementations() throws Exception {
        URL config = AiModelConfigParser.class.getProtectionDomain().getCodeSource().getLocation();
        URL api = AiModelDescriptor.class.getProtectionDomain().getCodeSource().getLocation();
        URL common = Experimental.class.getProtectionDomain().getCodeSource().getLocation();
        try (var loader = new URLClassLoader(new URL[]{config, api, common}, ClassLoader.getPlatformClassLoader())) {
            Class<?> parser = Class.forName(AiModelConfigParser.class.getName(), true, loader);
            assertThat(parser.getClassLoader()).isSameAs(loader);
            assertThat(parser.getMethod("parse", Map.class, boolean.class)
                    .invoke(null, Map.of(), false)).isEqualTo(Map.of());
            Class<?> factories = Class.forName(AiProviderFactories.class.getName(), true, loader);
            assertThat(factories.getMethod("discover").invoke(null)).isNotNull();
            for (String excluded : List.of("org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore",
                    "org.pangrova.ai.control.config.AiModelConfigParser",
                    "org.pangrova.ai.worker.provider.ConfiguredAiProviderRegistry",
                    "org.pangrova.ai.provider.openai.OpenAiProviderFactory",
                    "org.pangrova.ai.qwen.QwenProviderFactory",
                    "org.pangrova.protocol.v2.CapabilityInventory",
                    "org.pangrova.worker.jni.NativeLibraryLoader",
                    "com.fasterxml.jackson.databind.ObjectMapper", "org.postgresql.Driver")) {
                assertThatThrownBy(() -> loader.loadClass(excluded)).isInstanceOf(ClassNotFoundException.class);
            }
        }
    }
}
