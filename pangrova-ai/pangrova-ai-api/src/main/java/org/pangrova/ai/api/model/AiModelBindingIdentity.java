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

import org.pangrova.common.crypto.Sha256Digests;

import org.pangrova.common.api.annotation.Experimental;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Objects;

import org.pangrova.ai.api.capability.AiCapabilityDescriptor;
import org.pangrova.ai.api.embedding.EmbeddingModelBindingIdentity;
import org.pangrova.ai.api.enums.AiOperation;

/**
 * Computes the canonical deployment binding identity for one advertised AI
 * capability.
 *
 * <p>The binding identity is deliberately distinct from
 * {@link AiModelIdentity#signatureSha256(AiModelDescriptor)}: the public model
 * signature describes a model's routing and execution semantics, while the
 * binding identity additionally commits the Worker to the exact local serving
 * deployment, including the opaque credential reference. Two deployments of the
 * same model behind different credentials therefore share a public signature
 * but advertise different bindings, which is what makes the value usable as an
 * execution fence instead of a second copy of the signature.</p>
 */
@Experimental
public final class AiModelBindingIdentity {

    private static final String CONTRACT_VERSION = "pangrova.ai.binding.v1";

    private AiModelBindingIdentity() {}

    /** Computes the binding digest one Worker advertises for one capability. */
    public static byte[] sha256(
            AiModelDescriptor model, AiCapabilityDescriptor capability) {
        Objects.requireNonNull(model, "model must not be null");
        Objects.requireNonNull(capability, "capability must not be null");
        if (capability.operation() == AiOperation.EMBEDDING) {
            // The embedding catalog revision persists this exact digest, so the
            // Worker must keep producing the embedding-specific contract bytes.
            return EmbeddingModelBindingIdentity.sha256(
                    model.provider(), model.endpoint().toString(),
                    model.secretReference(), model.properties());
        }
        MessageDigest digest = Sha256Digests.sha256();
        AiModelIdentity.update(digest, CONTRACT_VERSION);
        AiModelIdentity.update(digest, capability.operation().name());
        AiModelIdentity.update(digest, model.provider().toLowerCase(Locale.ROOT));
        AiModelIdentity.update(digest, canonicalEndpoint(model.endpoint()));
        AiModelIdentity.update(digest, secretReferenceDigest(model.secretReference()));
        AiModelIdentity.updateCapability(digest, capability);
        AiModelIdentity.updateProperties(digest, model.properties());
        return digest.digest();
    }

    private static String canonicalEndpoint(URI endpoint) {
        URI normalized = Objects.requireNonNull(endpoint, "endpoint must not be null")
                .normalize();
        if (normalized.getScheme() == null || normalized.getHost() == null
                || normalized.getUserInfo() != null) {
            throw new IllegalArgumentException(
                    "endpoint must be an absolute network URI without user-info");
        }
        return normalized.toASCIIString();
    }

    /**
     * Commits to the credential reference without disclosing it. An explicitly
     * unauthenticated deployment has an empty reference and still yields a
     * stable digest.
     */
    private static String secretReferenceDigest(String secretReference) {
        MessageDigest digest = Sha256Digests.sha256();
        digest.update((secretReference == null ? "" : secretReference)
                .getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(digest.digest());
    }
}
