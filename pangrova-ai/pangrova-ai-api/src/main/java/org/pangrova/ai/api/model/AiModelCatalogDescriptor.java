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
package org.pangrova.ai.api.model;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * Immutable descriptor for a registered AI_COMPLETE or MULTIMODAL model
 * configuration. Credentials are stored only as opaque secret references.
 */
@Experimental
public record AiModelCatalogDescriptor(
        String name,
        AiModelKind kind,
        ProviderRoute route,
        GenerationContract contract,
        ServingLimits limits,
        int version,
        DeploymentFence deployment) {

    private static final int MAX_TEXT_BYTES = 1024;
    private static final int MAX_CAPABILITIES = 64;
    private static final long MAX_MEDIA_BYTES = 0xffff_ffffL;

    public AiModelCatalogDescriptor {
        requireText(name, "name");
        requireNonNull(kind, "kind");
        if (!kind.generative()) {
            throw new IllegalArgumentException("AI model catalog kind must be AI_COMPLETE or MULTIMODAL");
        }
        requireNonNull(route, "route");
        requireNonNull(contract, "contract");
        requireNonNull(limits, "limits");
        requireNonNull(deployment, "deployment");
        if (version < 0) {
            throw new IllegalArgumentException("version must be non-negative");
        }
        if (kind == AiModelKind.MULTIMODAL) {
            if (contract.maxMediaBytes() <= 0 || contract.maxMediaBytes() > MAX_MEDIA_BYTES) {
                throw new IllegalArgumentException("MULTIMODAL maxMediaBytes must be positive and bounded");
            }
        } else if (contract.maxMediaBytes() != 0) {
            throw new IllegalArgumentException("AI_COMPLETE must not declare a media-byte limit");
        }
    }

    public boolean isDeploymentBound() {
        return deployment.isBound();
    }

    public String provider() { return route.provider(); }
    public String endpoint() { return route.endpoint(); }
    public String apiKeySecret() { return route.apiKeySecret(); }
    public String model() { return contract.model(); }
    public List<String> capabilities() { return contract.capabilities(); }
    public int maxOutputTokens() { return contract.maxOutputTokens(); }
    public long maxMediaBytes() { return contract.maxMediaBytes(); }
    public int maxBatchSize() { return limits.maxBatchSize(); }
    public int maxRequestsPerSecond() { return limits.maxRequestsPerSecond(); }
    public String deploymentVersion() { return deployment.version(); }
    public String deploymentSignatureSha256() { return deployment.signatureSha256(); }

    public record ProviderRoute(String provider, String endpoint, String apiKeySecret) {
        public ProviderRoute {
            requireText(provider, "provider");
            requireText(endpoint, "endpoint");
            requireNonNull(apiKeySecret, "apiKeySecret");
            if (!apiKeySecret.isEmpty() && apiKeySecret.isBlank()) {
                throw new IllegalArgumentException(
                        "apiKeySecret must be a non-blank reference or canonical empty value");
            }
            URI uri = URI.create(endpoint);
            if (!uri.isAbsolute() || uri.getHost() == null || uri.getUserInfo() != null
                    || uri.getQuery() != null || uri.getFragment() != null) {
                throw new IllegalArgumentException(
                        "endpoint must be an absolute URI without user-info, query or fragment");
            }
            if (!"https".equalsIgnoreCase(uri.getScheme())
                    && !(apiKeySecret.isEmpty() && "http".equalsIgnoreCase(uri.getScheme())
                            && isLoopback(uri.getHost()))) {
                throw new IllegalArgumentException(
                        "endpoint must use HTTPS; HTTP is allowed only for an anonymous loopback deployment");
            }
        }

        private static boolean isLoopback(String host) {
            return "localhost".equalsIgnoreCase(host) || "127.0.0.1".equals(host)
                    || "::1".equals(host) || "[::1]".equals(host);
        }
    }

    public record GenerationContract(
            String model, List<String> capabilities, int maxOutputTokens, long maxMediaBytes) {
        private static final Comparator<String> CAPABILITY_ORDER = (left, right) ->
                Arrays.compareUnsigned(left.getBytes(StandardCharsets.UTF_8),
                        right.getBytes(StandardCharsets.UTF_8));

        public GenerationContract {
            requireText(model, "model");
            Objects.requireNonNull(capabilities, "capabilities");
            if (capabilities.isEmpty() || capabilities.size() > MAX_CAPABILITIES) {
                throw new IllegalArgumentException("capabilities must be bounded and non-empty");
            }
            var copy = new ArrayList<String>(capabilities);
            String previous = null;
            for (String capability : copy) {
                requireBoundedText(capability, "capability");
                if (previous != null && CAPABILITY_ORDER.compare(previous, capability) >= 0) {
                    throw new IllegalArgumentException(
                            "capabilities must be unique and canonically ordered");
                }
                previous = capability;
            }
            capabilities = List.copyOf(copy);
            if (maxOutputTokens <= 0) {
                throw new IllegalArgumentException("maxOutputTokens must be positive");
            }
            if (maxMediaBytes < 0 || maxMediaBytes > MAX_MEDIA_BYTES) {
                throw new IllegalArgumentException("maxMediaBytes must be non-negative and bounded");
            }
        }
    }

    public record ServingLimits(int maxBatchSize, int maxRequestsPerSecond) {
        public ServingLimits {
            if (maxBatchSize <= 0) {
                throw new IllegalArgumentException("maxBatchSize must be positive");
            }
            if (maxRequestsPerSecond <= 0) {
                throw new IllegalArgumentException("maxRequestsPerSecond must be positive");
            }
        }
    }

    public record DeploymentFence(String version, String signatureSha256) {
        public DeploymentFence {
            requireNonNull(version, "deploymentVersion");
            requireNonNull(signatureSha256, "deploymentSignatureSha256");
            boolean hasVersion = !version.isBlank();
            boolean hasSignature = !signatureSha256.isBlank();
            if (hasVersion != hasSignature) {
                throw new IllegalArgumentException(
                        "deployment version and signature must be present together");
            }
            if (hasSignature && !Sha256Digests.isSha256Hex(signatureSha256)) {
                throw new IllegalArgumentException(
                        "deploymentSignatureSha256 must be 64 lowercase hexadecimal characters");
            }
        }

        public static DeploymentFence unbound() { return new DeploymentFence("", ""); }
        public boolean isBound() { return !version.isBlank(); }
    }

    private static void requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " required");
        }
        requireBoundedText(value, fieldName);
    }

    private static void requireBoundedText(String value, String fieldName) {
        if (value == null || value.isBlank() || value.length() > MAX_TEXT_BYTES
                || value.getBytes(StandardCharsets.UTF_8).length > MAX_TEXT_BYTES
                || value.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException(fieldName + " is invalid");
        }
    }

    private static void requireNonNull(Object value, String fieldName) {
        if (value == null) {
            throw new IllegalArgumentException(fieldName + " must not be null");
        }
    }
}
