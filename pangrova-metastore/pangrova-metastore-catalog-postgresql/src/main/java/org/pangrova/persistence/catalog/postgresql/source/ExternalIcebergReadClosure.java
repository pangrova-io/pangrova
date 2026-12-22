package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;

import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

/** V161 read-only representation. Encoding is not observation, a signature, or read authorization. */
final class ExternalIcebergReadClosure {
    static final String PROFILE = "external-iceberg-exact-read-closure-v1";
    static final int MAX_PAYLOAD_BYTES = 4 * 1024 * 1024;
    static final int MAX_OBJECTS = 1024;

    private ExternalIcebergReadClosure() {}

    record Identity(SourceCatalogDeployment deployment, String tenant, String schema, String table,
            String registrationId, String root, UUID tableUuid, long snapshot, long sequence,
            String metadataUri, String schemaSha256, String scopeSha256) {
        Identity {
            if (deployment == null || tableUuid == null || snapshot <= 0 || sequence <= 0
                    || !Sha256Digests.isSha256Hex(schemaSha256) || !Sha256Digests.isSha256Hex(scopeSha256)
                    || List.of(tenant, schema, table, registrationId).stream().anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("Incomplete external Iceberg read identity");
            }
            var provider = StorageObjectScope.requireRemoteProvider(root);
            StorageObjectScope.object(provider.name().toLowerCase(Locale.ROOT), root, metadataUri);
        }
    }

    record Body(String profile, Identity identity, List<MetadataReceipt> members) {
        Body {
            if (!PROFILE.equals(profile) || identity == null || members == null
                    || members.isEmpty() || members.size() > MAX_OBJECTS) {
                throw new IllegalArgumentException("Invalid bounded external Iceberg read closure");
            }
            var provider = StorageObjectScope.requireRemoteProvider(identity.root());
            String scheme = provider.name().toLowerCase(Locale.ROOT);
            var seen = new HashSet<String>();
            for (var member : members) {
                StorageObjectScope.object(scheme, identity.root(), member.uri());
                var revision = member.revision();
                if (!seen.add(member.uri()) || revision.provider() != provider
                        || !Sha256Digests.equalSha256(revision.scopeSha256(), identity.scopeSha256())) {
                    throw new IllegalArgumentException("External Iceberg read closure exceeds its exact inventory");
                }
            }
            if (!seen.contains(identity.metadataUri())) {
                throw new IllegalArgumentException("External Iceberg read closure lacks its fixed metadata");
            }
            members = members.stream().sorted(Comparator.comparing(MetadataReceipt::uri)).toList();
        }
    }

    private record Payload(Body body, String digest) {}

    /** Caller must pass only SDK-observed and independently read back host receipts. */
    static byte[] encode(Identity identity, List<MetadataReceipt> observedMembers) throws IOException {
        var body = new Body(PROFILE, identity, observedMembers);
        var mapper = JsonMapperFactory.shared();
        var bytes = mapper.writeValueAsBytes(new Payload(body, Sha256Digests.sha256Hex(
                mapper.writeValueAsBytes(body))));
        requireSize(bytes);
        return bytes;
    }

    /** Verified bytes from the signed report owner, not from an HTTP or SQL parameter. */
    static final class SignedInventory {
        private final Body body;
        private final byte[] encoded;

        private SignedInventory(Body body, byte[] encoded) {
            this.body = body;
            this.encoded = encoded;
        }

        Body body() { return body; }
        byte[] encoded() { return encoded.clone(); }

        void requireIntent(JdbcExternalTableMetadata.Intent intent, SourceCatalogDeployment deployment) {
            var id = body.identity();
            var key = intent.key();
            if (!"iceberg".equals(intent.formatProvider()) || !deployment.equals(id.deployment())
                    || !key.tenant().equals(id.tenant()) || !key.table().schema().equals(id.schema())
                    || !key.table().table().equals(id.table()) || !intent.registrationId().equals(id.registrationId())
                    || !intent.metadataUri().equals(id.metadataUri()) || intent.version() != id.snapshot()
                    || !Sha256Digests.equalSha256(intent.location().revisionScopeSha256(), id.scopeSha256())) {
                throw new IllegalArgumentException("External Iceberg inventory differs from its authorized intent");
            }
        }
    }

    static SignedInventory authenticate(byte[] document, String signedDocumentSha256) throws IOException {
        requireSize(document);
        byte[] original = document.clone();
        if (!Sha256Digests.equalSha256(signedDocumentSha256, Sha256Digests.sha256Hex(original))) {
            throw new IllegalArgumentException("External Iceberg inventory differs from its signed document");
        }
        return new SignedInventory(decodeBody(original), original);
    }

    /** Decode only against the original owner; old OBSERVED metadata is not this profile. */
    static Body decode(ExternalSourceRegistration stored, SourceCatalogDeployment deployment) throws IOException {
        byte[] bytes = stored.payload();
        requireSize(bytes);
        var body = decodeBody(bytes);
        var id = body.identity();
        var key = stored.key();
        var metadata = body.members().stream().filter(member -> member.uri().equals(id.metadataUri()))
                .findFirst().orElseThrow();
        var hex = HexFormat.of();
        if (!deployment.equals(id.deployment()) || stored.originRevision() != deployment.revision()
                || !key.tenant().equals(id.tenant()) || !key.table().schema().equals(id.schema())
                || !key.table().table().equals(id.table()) || !stored.registrationId().equals(id.registrationId())
                || !stored.datasetUri().equals(id.root()) || stored.version() != id.snapshot()
                || !Sha256Digests.equalSha256(hex.formatHex(stored.schemaSha256()), id.schemaSha256())
                || !Sha256Digests.equalSha256(hex.formatHex(stored.manifestSha256()), metadata.sha256())) {
            throw new IllegalArgumentException("External Iceberg read closure differs from its durable owner");
        }
        return body;
    }

    private static Body decodeBody(byte[] bytes) throws IOException {
        var mapper = JsonMapperFactory.shared();
        var payload = mapper.readValue(bytes, Payload.class);
        if (payload == null || payload.body() == null
                || !Sha256Digests.equalSha256(payload.digest(), Sha256Digests.sha256Hex(
                        mapper.writeValueAsBytes(payload.body())))) {
            throw new IllegalArgumentException("External Iceberg read closure digest differs");
        }
        // Checksum binds the complete accepted Body; neither a caller-supplied checksum nor this
        // codec establishes observation. One canonical encoding also excludes ambiguous JSON.
        if (!Arrays.equals(bytes, mapper.writeValueAsBytes(payload))) {
            throw new IllegalArgumentException("External Iceberg read closure must use canonical encoding");
        }
        return payload.body();
    }

    private static void requireSize(byte[] bytes) {
        if (bytes.length == 0 || bytes.length > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("External Iceberg read closure exceeds the V161 payload limit");
        }
    }
}
