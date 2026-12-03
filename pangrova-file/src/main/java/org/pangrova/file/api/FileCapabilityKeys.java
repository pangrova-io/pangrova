package org.pangrova.file.api;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;
import org.pangrova.security.api.secret.SecretReference;
import org.pangrova.security.api.secret.SecretResolver;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Storage-owned generation configuration; configuration values are external references, not key material. */
@Internal
public record FileCapabilityKeys(UUID activeGeneration, Map<UUID, SecretReference> generations) {
    public FileCapabilityKeys {
        Objects.requireNonNull(activeGeneration);
        generations = Map.copyOf(generations);
        if (generations.values().stream().anyMatch(reference -> reference.tenantId() != null)) {
            throw new IllegalArgumentException("FILE capability generation requires a cluster secret reference");
        }
    }

    @Override public Map<UUID, SecretReference> generations() { return Map.copyOf(generations); }

    public ManagedFileCapabilityKeyring open(SecretResolver resolver) {
        Objects.requireNonNull(resolver);
        return ManagedFileCapabilityKeyring.resolve(activeGeneration, generations, resolver::resolve);
    }

    @Override public String toString() {
        return "FileCapabilityKeys[generationCount=" + generations.size() + ", references=REDACTED]";
    }
}
