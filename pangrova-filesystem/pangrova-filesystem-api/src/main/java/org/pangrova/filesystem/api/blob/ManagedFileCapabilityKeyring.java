package org.pangrova.filesystem.api.blob;

import org.pangrova.common.api.annotation.Internal;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

/**
 * Host-owned storage capability generation registry. Exactly one configured generation may mint;
 * retained generations verify only. No storage or query authorization is granted by this registry.
 */
@Internal
public final class ManagedFileCapabilityKeyring implements AutoCloseable {
    private static final int MAX_GENERATIONS = 64;
    private final UUID active;
    private final Map<UUID, ManagedFileCapabilitySigner> keys;
    private boolean closed;

    private ManagedFileCapabilityKeyring(UUID active, Map<UUID, ManagedFileCapabilitySigner> keys) {
        this.active = active;
        this.keys = Map.copyOf(keys);
    }

    /**
     * Resolves the host's explicit external references through its existing secret service. The
     * signer owns independently copied key material; no returned value contains a secret.
     */
    public static <R> ManagedFileCapabilityKeyring resolve(UUID active, Map<UUID, R> references,
            Function<? super R, String> resolve) {
        Objects.requireNonNull(active);
        Objects.requireNonNull(resolve);
        var configured = Map.copyOf(references);
        if (configured.isEmpty() || configured.size() > MAX_GENERATIONS || !configured.containsKey(active)) {
            throw new IllegalArgumentException("FILE capability requires one active bounded configured generation");
        }
        var keys = new HashMap<UUID, ManagedFileCapabilitySigner>();
        try {
            configured.forEach((generation, reference) -> {
                byte[] decoded = ManagedFileCapabilitySigner.decodeBase64Secret(resolve.apply(reference));
                try {
                    keys.put(generation, new ManagedFileCapabilitySigner(decoded));
                } finally {
                    java.util.Arrays.fill(decoded, (byte) 0);
                }
            });
            return new ManagedFileCapabilityKeyring(active, keys);
        } catch (RuntimeException | Error failure) {
            keys.values().forEach(ManagedFileCapabilitySigner::close);
            throw failure;
        }
    }

    public synchronized UUID activeGeneration() {
        requireOpen();
        return active;
    }

    public synchronized ExactManagedFileReference exactReference(ManagedFileRevision selected) {
        requireOpen();
        return keys.get(active).exactReference(active, selected);
    }

    /** Verifies only the explicit retained generation of the original locator. */
    public synchronized void requireExactReference(ExactManagedFileReference reference, ManagedFileRevision selected) {
        requireOpen();
        var key = keys.get(reference.keyGeneration());
        if (key == null) throw new IllegalArgumentException("FILE capability generation is not retained");
        key.requireExactReference(reference, selected);
    }

    /** Destroys all host-owned key material after its current consumers have joined. */
    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            keys.values().forEach(ManagedFileCapabilitySigner::close);
        }
    }

    private void requireOpen() {
        if (closed) throw new IllegalStateException("FILE capability keyring is closed");
    }
}
