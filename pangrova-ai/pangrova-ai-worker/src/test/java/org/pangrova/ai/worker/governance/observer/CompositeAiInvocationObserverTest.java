/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.ai.worker.governance.observer;

import org.pangrova.ai.api.invocation.AiInvocationObserver;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.api.enums.AiExecutionMode;
import org.pangrova.ai.api.enums.AiFinishReason;
import org.pangrova.ai.api.enums.AiOperation;
import org.pangrova.ai.api.exception.AiInvocationException;
import org.pangrova.ai.api.invocation.AiInvocationRequest;
import org.pangrova.ai.api.invocation.AiInvocationResult;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CompositeAiInvocationObserverTest {
    @Test
    void discoversExternalObserverAlongsideTheDefaultLogger(@TempDir Path root) throws Exception {
        var service = root.resolve("META-INF/services").resolve(AiInvocationObserver.class.getName());
        Files.createDirectories(service.getParent());
        Files.writeString(service, RecordingObserver.class.getName() + "\n");
        var request = new AiInvocationRequest("example", "tenant", "principal", "query", "trace",
                "model", "v1", new byte[32], "v1", AiOperation.TEXT_GENERATION, AiExecutionMode.SYNC,
                Optional.empty(), List.of(new AiInvocationRequest.TextInput("hello")), null, Instant.MAX,
                "sample-key", Map.of());
        var result = new AiInvocationResult("example", "model", "v1",
                List.of(new AiInvocationResult.TextOutput("world")), "", AiFinishReason.COMPLETE, Map.of());
        ClassLoader parent = Thread.currentThread().getContextClassLoader();
        try (var loader = new URLClassLoader(new URL[]{root.toUri().toURL()}, parent)) {
            Thread.currentThread().setContextClassLoader(loader);
            CompositeAiInvocationObserver.discover().onSuccess(request, result);
            assertThat(RecordingObserver.LAST_RESULT.get()).isSameAs(result);
        } finally {
            RecordingObserver.LAST_RESULT.remove();
            Thread.currentThread().setContextClassLoader(parent);
        }
    }

    public static final class RecordingObserver implements AiInvocationObserver {
        private static final ThreadLocal<AiInvocationResult> LAST_RESULT = new ThreadLocal<>();

        @Override
        public void onSuccess(AiInvocationRequest request, AiInvocationResult result) {
            LAST_RESULT.set(result);
        }

        @Override
        public void onFailure(AiInvocationRequest request, AiInvocationException failure) {
            throw new AssertionError("Unexpected invocation failure", failure);
        }
    }

    @Test
    void observerFanoutContinuesAfterOneObserverFails() {
        AtomicInteger delivered = new AtomicInteger();
        AiInvocationObserver failing = new AiInvocationObserver() {
            @Override
            public void onSuccess(
                    org.pangrova.ai.api.invocation.AiInvocationRequest request,
                    org.pangrova.ai.api.invocation.AiInvocationResult result) {
                throw new IllegalStateException("first failure");
            }

            @Override
            public void onFailure(
                    org.pangrova.ai.api.invocation.AiInvocationRequest request,
                    org.pangrova.ai.api.exception.AiInvocationException failure) {
                throw new IllegalStateException("first failure");
            }
        };
        AiInvocationObserver succeeding = new AiInvocationObserver() {
            @Override
            public void onSuccess(
                    org.pangrova.ai.api.invocation.AiInvocationRequest request,
                    org.pangrova.ai.api.invocation.AiInvocationResult result) {
                delivered.incrementAndGet();
            }

            @Override
            public void onFailure(
                    org.pangrova.ai.api.invocation.AiInvocationRequest request,
                    org.pangrova.ai.api.exception.AiInvocationException failure) {
                delivered.incrementAndGet();
            }
        };

        assertThatThrownBy(() -> CompositeAiInvocationObserver.notifyObservers(
                List.of(failing, succeeding),
                observer -> observer.onSuccess(null, null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("first failure");
        assertThat(delivered).hasValue(1);
    }
}
