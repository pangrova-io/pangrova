package org.pangrova.filesystem.api.blob;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import javax.crypto.Mac;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.UUID;

/** Shared Worker-local capability signer for governed FILE references; not a source authorization port. */
@Internal
public final class ManagedFileCapabilitySigner implements AutoCloseable {
    private static final int MINIMUM_KEY_BYTES = 32;
    private static final byte[] DERIVATION_CONTEXT =
            "pangrova-file-capability-v2".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] EXACT_DERIVATION_CONTEXT =
            "pangrova-file-capability-exact-v1".getBytes(StandardCharsets.US_ASCII);
    private final byte[] masterKey;
    private boolean destroyed;

    /** Copies externally resolved cluster key material for this Worker-owned lifetime. */
    public ManagedFileCapabilitySigner(byte[] masterKey) {
        if (masterKey == null || masterKey.length < MINIMUM_KEY_BYTES) {
            throw new IllegalArgumentException("FILE capability key must contain at least 32 bytes");
        }
        this.masterKey = masterKey.clone();
    }

    /** Decodes canonical externally resolved key material, rejecting incomplete keys. */
    public static byte[] decodeBase64Secret(String resolvedSecret) {
        if (resolvedSecret == null || resolvedSecret.isBlank()) {
            throw new IllegalArgumentException("FILE capability secret must not be empty");
        }
        final byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(resolvedSecret.trim());
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("FILE capability secret must be canonical base64", failure);
        }
        if (!Base64.getEncoder().encodeToString(decoded).equals(resolvedSecret.trim())
                || decoded.length < MINIMUM_KEY_BYTES) {
            Arrays.fill(decoded, (byte) 0);
            throw new IllegalArgumentException("FILE capability secret must be canonical base64 of at least 32 bytes");
        }
        return decoded;
    }

    /** Signs only a canonical tenant-scoped content identity, after the caller establishes publication. */
    public synchronized String sign(BlobObjectId object, String mimeType) {
        if (destroyed) throw new IllegalStateException("FILE capability signer is closed");
        if (mimeType == null || !mimeType.matches("[a-z0-9][a-z0-9!#$&^_.+-]*/[a-z0-9][a-z0-9!#$&^_.+-]*")) {
            throw new IllegalArgumentException("FILE capability requires a canonical MIME type");
        }
        byte[] tenantKey = tenantKey(DERIVATION_CONTEXT, object.tenantScope());
        try {
            Mac mac = Sha256Digests.hmacSha256(tenantKey);
            update(mac, object.tenantScope());
            update(mac, mimeType);
            update(mac, Long.toString(object.size()));
            update(mac, object.checksum());
            return HexFormat.of().formatHex(mac.doFinal());
        } finally {
            Arrays.fill(tenantKey, (byte) 0);
        }
    }

    /** Constructs the shared AI/Stage governed identity from exact immutable content. */
    public String governedUri(BlobObjectId object, String mimeType) {
        return "pangrova-blob://v2/" + object.tenantScope() + "/" + sign(object, mimeType) + "/" + object.checksum();
    }

    /** Mints a distinct logical exact reference only after the caller proves the selected retained publication. */
    synchronized ExactManagedFileReference exactReference(UUID generation, ManagedFileRevision selected) {
        if (destroyed) throw new IllegalStateException("FILE capability signer is closed");
        var object = selected.object();
        var revision = selected.revision();
        byte[] tenantKey = tenantKey(EXACT_DERIVATION_CONTEXT, object.tenantScope());
        try {
            Mac mac = Sha256Digests.hmacSha256(tenantKey);
            update(mac, object.tenantScope());
            update(mac, selected.publicationId().toString());
            update(mac, generation.toString());
            update(mac, selected.mimeType());
            update(mac, Long.toString(object.size()));
            update(mac, object.checksum());
            update(mac, revision.provider().name());
            update(mac, revision.scopeSha256());
            update(mac, revision.objectKey());
            update(mac, revision.versionId());
            return new ExactManagedFileReference(selected.publicationId(), generation, object, selected.mimeType(),
                    HexFormat.of().formatHex(mac.doFinal()));
        } finally {
            Arrays.fill(tenantKey, (byte) 0);
        }
    }

    /** Checks that the opaque reference denotes exactly the currently authorized selected FILE revision. */
    synchronized void requireExactReference(ExactManagedFileReference reference, ManagedFileRevision selected) {
        var expected = exactReference(reference.keyGeneration(), selected);
        if (!expected.publicationId().equals(reference.publicationId()) || !expected.object().equals(reference.object())
                || !expected.mimeType().equals(reference.mimeType())
                || !MessageDigest.isEqual(expected.capability().getBytes(StandardCharsets.US_ASCII),
                        reference.capability().getBytes(StandardCharsets.US_ASCII))) {
            throw new IllegalArgumentException("Managed FILE reference differs from its selected immutable revision");
        }
    }

    private byte[] tenantKey(byte[] context, String tenantScope) {
        Mac derivation = Sha256Digests.hmacSha256(masterKey);
        derivation.update(context);
        derivation.update((byte) 0);
        return derivation.doFinal(tenantScope.getBytes(StandardCharsets.US_ASCII));
    }

    @Override
    public synchronized void close() {
        Arrays.fill(masterKey, (byte) 0);
        destroyed = true;
    }

    private static void update(Mac mac, String value) {
        mac.update(value.getBytes(StandardCharsets.UTF_8));
        mac.update((byte) 0);
    }
}
