package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RaftLogId;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.copyDigest;

/**
 * Canonical original source bootstrap and catalog-configuration qualification
 * encodings. These are the exact typed operator artifacts accepted by the
 * production Rust MetaServer; the signer keys and signatures are supplied by
 * the independent operator signer and are never generated here.
 */
@Internal
public final class SourceBootstrapCodec {
    public static final ByteString SOURCE_SCOPE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final byte[] STORAGE_DOMAIN = ascii("PANGROVA-META-STORAGE-V1\0");
    private static final byte[] ROSTER_DOMAIN = ascii("PANGROVA-META-INITIAL-SOURCE-AUTHORITY-ROSTER-V17\0");
    private static final byte[] IMMUTABLE_TENANTS_DOMAIN = ascii("PANGROVA-META-IMMUTABLE-TENANTS-V17\0");
    private static final byte[] ROSTER_ROOT_DOMAIN = ascii("PANGROVA-META-SOURCE-ROSTER-ROOT-V17\0");
    private static final byte[] TENANT_ROSTER_DOMAIN = ascii("PANGROVA-META-SQL-ROSTER-TENANT-V17\0");
    private static final byte[] POLICY_DOMAIN = ascii("PANGROVA-META-SECURITY-SOURCE-SCOPE-POLICY-V17\0");
    private static final byte[] FRAME_POLICY_DOMAIN =
            ascii("PANGROVA-META-ORIGINAL-SOURCE-FRAME-PROVIDER-POLICY-V17\0");
    private static final byte[] CATALOG_POLICY_DOMAIN =
            ascii("PANGROVA-META-ORIGINAL-CATALOG-CONFIG-PROVIDER-POLICY-V17\0");
    private static final byte[] PAGE_DOMAIN = ascii("PANGROVA-META-ORIGINAL-SOURCE-BOOTSTRAP-PAGE-V17\0");
    private static final byte[] EVIDENCE_DOMAIN =
            ascii("PANGROVA-META-ORIGINAL-INITIAL-SOURCE-AUTHORITY-READBACK-V17\0");
    private static final byte[] PAGE_OP_DOMAIN = ascii("PANGROVA-META-SOURCE-BOOTSTRAP-PAGE-OPERATION-V17\0");
    private static final byte[] COMPLETE_OP_DOMAIN =
            ascii("PANGROVA-META-SOURCE-BOOTSTRAP-COMPLETE-OPERATION-V17\0");
    private static final byte[] BOOTSTRAP_INTENT_DOMAIN = ascii("PANGROVA-META-SOURCE-BOOTSTRAP-ROOT-INTENT-V17\0");
    private static final byte[] SOURCE_INTENT_DOMAIN = ascii("PANGROVA-META-ORIGINAL-SOURCE-PUBLICATION-V17\0");
    private static final byte[] ROLE_ACCEPTANCE_DOMAIN = ascii("pangrova-independent-role-acceptance-v1");
    private static final long FEATURE_ROOT_DIRECTORY = 64L;
    private static final long FEATURE_SOURCE_PUBLICATION = 256L;
    private static final int KIND_SOURCE_ACL = 39;
    private static final int KIND_SOURCE_SQL_SESSION = 46;
    private static final int KIND_SCOPE_RECOVERY_PENDING = 53;
    private static final int MAX_ID = 128;
    private static final int PROVIDER_S3 = 1;
    private static final int PROVIDER_OSS = 2;
    private static final int REQUIRED_FRAME_PURPOSES = 15;
    private static final int SEMANTIC_DEFINITIONS = 16;
    private static final int TASK_WINDOW_ORIGINALS = 32;
    private static final int MATERIALIZATION_DEFINITIONS = 256;
    private static final int STREAM_DEFINITIONS = 128;
    private static final int QUALITY_RESULTS = 64;
    private static final int MAX_OBJECT_KEY_BYTES = 2048;
    private static final int MAX_VERSION_BYTES = 1024;
    private static final int MAX_NAME_BYTES = 1024;
    private static final int MAX_INITIAL_RECORDS = 4096;
    private static final long MAX_INITIAL_BYTES = 16L * 1024 * 1024;
    private static final long MAX_REFERENCE_RECORDS = 1_000_000L;
    private static final long MAX_REFERENCE_BYTES = 512L * 1024 * 1024;
    private static final int MAX_SOURCE_POLICY_RECORDS = 512;
    private static final long MAX_SOURCE_POLICY_BYTES = 8L * 1024 * 1024;
    private static final int MAX_BOOTSTRAP_ROWS = 128;
    private static final int MAX_TEXT_ITEMS = 4096;
    private static final int MAX_ACL_PAYLOAD_BYTES = 1024 * 1024;
    private static final int MAX_PREFIX_BYTES = 800;
    private static final int MAX_PAGE_BYTES = 1280 * 1024;
    private static final int MAX_EVIDENCE_BYTES = 8192;
    private static final int MAX_ROLE_BODY = 4096;
    private static final byte[] ZERO_SIGNATURE = new byte[64];
    private static final int SIGNER_AND_SIGNATURE_BYTES = 32 + ZERO_SIGNATURE.length;
    private static final int MAX_FRAME_BYTES = 65535;
    private static final int CATALOG_CELL_TAG = 6;
    private static final int ACL_TAG = 30;
    private static final int SESSION_ROSTER_TAG = 36;
    private static final int ACL_MEMBERSHIP_TAG = 2;
    private static final int ACL_REVISION_TAG = 6;
    private static final int ACL_ICEBERG_READ_TAG = 7;
    private static final int ACL_GENERATED_WRITE_TAG = 11;
    private static final int MAX_READ_COLUMNS = 1024;
    private static final int MAX_OBJECT_HOST_BYTES = 253;
    private static final String ZERO_DIGEST = "0".repeat(64);
    private static final int SESSION_ROSTER_FIELD_TAG = 4;
    private static final int ACL_TENANT_FIELD_TAG = 1;
    private static final int ROW_CHECKSUM_BYTES = 32;
    private static final int ROW_TRAILING_RECORD_BYTES = 8;
    private static final int ROW_ENVELOPE_BYTES = 56;
    private static final int ROW_FRAME_BYTES = Byte.BYTES + Integer.BYTES;
    private static final int FEATURE_OFFSET = 4;
    private static final int REVISION_OFFSET = 12;
    private static final int PAYLOAD_LENGTH_OFFSET = 20;
    private static final int HEADER_FEATURES_END = 12;
    private static final int U32_TOP_SHIFT = 24;
    private static final int U32_MID_SHIFT = 16;
    private static final int U32_LOW_SHIFT = 8;
    private static final int U64_TOP_SHIFT = 56;
    private static final int BYTE_MASK = 0xff;
    private static final long BYTE_MASK_LONG = 0xffL;
    private static final int FIXTURE_SIGNER_BYTES = 40;
    private static final int CATALOG_POLICY_TAG = 31;

    private SourceBootstrapCodec() {}

    public record LogId(long term, long node, long index) {
        public LogId {
            if (term < 0 || node < 0 || index < 0 || (index == 0 && term != 0)) {
                throw new IllegalArgumentException("Invalid persisted log index");
            }
        }

        void appendPayload(ByteArrayOutputStream out) {
            writeU64(out, term);
            writeU64(out, node);
            writeU64(out, index);
        }

        private RaftLogId wire() {
            return RaftLogId.newBuilder().setTerm(term).setNodeId(node).setIndex(index).build();
        }
    }

    public record ManifestRef(int provider, byte[] scopeSha256, String objectKey, String versionId,
                              long sizeBytes, byte[] contentSha256) {
        public ManifestRef {
            requireProvider(provider);
            scopeSha256 = copyDigest(scopeSha256, "manifest scope");
            contentSha256 = copyDigest(contentSha256, "manifest content");
            requireText(objectKey, "manifest object key", MAX_OBJECT_KEY_BYTES);
            requireText(versionId, "manifest version", MAX_VERSION_BYTES);
            if (sizeBytes < 1) throw new IllegalArgumentException("Invalid manifest size");
        }

        @Override public byte[] scopeSha256() { return scopeSha256.clone(); }
        @Override public byte[] contentSha256() { return contentSha256.clone(); }

        void append(ByteArrayOutputStream out) {
            out.write(provider);
            out.writeBytes(scopeSha256);
            frame(out, objectKey.getBytes(StandardCharsets.UTF_8));
            frame(out, versionId.getBytes(StandardCharsets.UTF_8));
            writeU64(out, sizeBytes);
            out.writeBytes(contentSha256);
        }
    }

    public record FramePolicy(int provider, byte[] scopeSha256, String keyPrefix, int purposeMask) {
        public FramePolicy {
            requireProvider(provider);
            scopeSha256 = copyDigest(scopeSha256, "frame scope");
            requirePrefix(keyPrefix);
            int optional = SEMANTIC_DEFINITIONS | TASK_WINDOW_ORIGINALS | QUALITY_RESULTS
                    | STREAM_DEFINITIONS | MATERIALIZATION_DEFINITIONS;
            if ((purposeMask & ~optional) != REQUIRED_FRAME_PURPOSES) {
                throw new IllegalArgumentException("Invalid source frame purposes");
            }
        }

        @Override public byte[] scopeSha256() { return scopeSha256.clone(); }

        /** Hash of the canonical frame-provider policy commitment. */
        public byte[] commitment() {
            var out = new ByteArrayOutputStream();
            out.writeBytes(FRAME_POLICY_DOMAIN);
            append(out);
            return sha256(out.toByteArray());
        }

        void append(ByteArrayOutputStream out) {
            out.write(provider);
            out.writeBytes(scopeSha256);
            if (purposeMask >= MATERIALIZATION_DEFINITIONS) {
                out.write(0);
                out.write(purposeMask >>> Byte.SIZE);
            }
            out.write(purposeMask);
            frame(out, keyPrefix.getBytes(StandardCharsets.UTF_8));
        }
    }

    public record CatalogConfigPolicy(int provider, byte[] scopeSha256, String keyPrefix) {
        public CatalogConfigPolicy {
            requireProvider(provider);
            scopeSha256 = copyDigest(scopeSha256, "catalog config scope");
            requirePrefix(keyPrefix);
        }

        @Override public byte[] scopeSha256() { return scopeSha256.clone(); }

        /** Hash of the canonical catalog-config provider policy commitment. */
        public byte[] commitment() {
            var out = new ByteArrayOutputStream();
            out.writeBytes(CATALOG_POLICY_DOMAIN);
            append(out);
            return sha256(out.toByteArray());
        }

        void append(ByteArrayOutputStream out) {
            out.write(provider);
            out.writeBytes(scopeSha256);
            frame(out, keyPrefix.getBytes(StandardCharsets.UTF_8));
        }
    }

    public record InitialAuthority(ManifestRef manifest, byte[] semanticRosterSha256,
            byte[] originAuthoritySha256, long records, long bytes, long authorizationRevision,
            long maxKeyBytes, long maxValueBytes, long referenceRecords, long referenceBytes, int pages) {
        public InitialAuthority {
            Objects.requireNonNull(manifest);
            semanticRosterSha256 = copyDigest(semanticRosterSha256, "semantic roster");
            originAuthoritySha256 = copyDigest(originAuthoritySha256, "origin authority");
            if (records <= 0 || records > MAX_INITIAL_RECORDS || bytes <= 0 || bytes > MAX_INITIAL_BYTES
                    || authorizationRevision == 0 || maxKeyBytes == 0 || maxValueBytes == 0
                    || maxKeyBytes > bytes || maxValueBytes > bytes
                    || referenceRecords <= 0 || referenceRecords > MAX_REFERENCE_RECORDS
                    || referenceBytes <= 0 || referenceBytes > MAX_REFERENCE_BYTES
                    || pages <= 0 || pages > records
                    || pages < (records + MAX_BOOTSTRAP_ROWS - 1) / MAX_BOOTSTRAP_ROWS) {
                throw new IllegalArgumentException("Invalid initial source authority checkpoint");
            }
        }

        @Override public byte[] semanticRosterSha256() { return semanticRosterSha256.clone(); }
        @Override public byte[] originAuthoritySha256() { return originAuthoritySha256.clone(); }

        private void requirePageSize(int count) {
            long otherPages = pages - 1L;
            long remaining = records - count;
            if (remaining < otherPages || remaining > otherPages * MAX_BOOTSTRAP_ROWS) {
                throw new IllegalArgumentException("Page row count cannot satisfy the initial authority");
            }
        }

        void append(ByteArrayOutputStream out) {
            manifest.append(out);
            out.writeBytes(semanticRosterSha256);
            out.writeBytes(originAuthoritySha256);
            for (long value : new long[]{records, bytes, authorizationRevision, maxKeyBytes,
                    maxValueBytes, referenceRecords, referenceBytes}) {
                writeU64(out, value);
            }
            writeU32(out, pages);
        }
    }

    public record SourcePolicy(long maximumRecords, long maximumBytes, long watchEvents,
            long catalogBaselineMaxRecords, long catalogBaselineMaxBytes, FramePolicy frame,
            CatalogConfigPolicy catalogConfig, byte[] nativeReleaseSignerSha256,
            byte[] frameProviderSignerSha256, byte[] bootstrapAuthoritySignerSha256,
            byte[] catalogConfigSignerSha256, InitialAuthority initialAuthority) {
        public SourcePolicy {
            if (maximumRecords == 0 || maximumRecords > MAX_SOURCE_POLICY_RECORDS || maximumBytes == 0
                    || maximumBytes > MAX_SOURCE_POLICY_BYTES || watchEvents == 0
                    || catalogBaselineMaxRecords == 0 || catalogBaselineMaxRecords > MAX_SOURCE_POLICY_RECORDS
                    || catalogBaselineMaxBytes == 0 || catalogBaselineMaxBytes > MAX_SOURCE_POLICY_BYTES
                    || catalogBaselineMaxRecords > maximumRecords
                    || catalogBaselineMaxBytes > maximumBytes) {
                throw new IllegalArgumentException("Invalid source scope policy bounds");
            }
            Objects.requireNonNull(frame);
            Objects.requireNonNull(catalogConfig);
            Objects.requireNonNull(initialAuthority);
            nativeReleaseSignerSha256 = copyDigest(nativeReleaseSignerSha256, "native release signer");
            frameProviderSignerSha256 = copyDigest(frameProviderSignerSha256, "frame provider signer");
            bootstrapAuthoritySignerSha256 = copyDigest(bootstrapAuthoritySignerSha256, "bootstrap authority signer");
            catalogConfigSignerSha256 = copyDigest(catalogConfigSignerSha256, "catalog config signer");
            if (frame.provider == catalogConfig.provider
                    && Arrays.equals(frame.scopeSha256, catalogConfig.scopeSha256)) {
                String framePrefix = frame.keyPrefix;
                String catalogPrefix = catalogConfig.keyPrefix;
                if (framePrefix.equals(catalogPrefix) || framePrefix.startsWith(catalogPrefix + "/")
                        || catalogPrefix.startsWith(framePrefix + "/")) {
                    throw new IllegalArgumentException("Frame and catalog config prefixes overlap");
                }
            }
            if (initialAuthority.records > maximumRecords || initialAuthority.bytes > maximumBytes) {
                throw new IllegalArgumentException("Initial authority exceeds source scope policy");
            }
        }

        @Override public byte[] nativeReleaseSignerSha256() { return nativeReleaseSignerSha256.clone(); }
        @Override public byte[] frameProviderSignerSha256() { return frameProviderSignerSha256.clone(); }
        @Override public byte[] bootstrapAuthoritySignerSha256() { return bootstrapAuthoritySignerSha256.clone(); }
        @Override public byte[] catalogConfigSignerSha256() { return catalogConfigSignerSha256.clone(); }

        /** Hash of the complete canonical source scope policy commitment. */
        public byte[] commitment() {
            var out = new ByteArrayOutputStream();
            out.writeBytes(POLICY_DOMAIN);
            append(out);
            return sha256(out.toByteArray());
        }

        void append(ByteArrayOutputStream out) {
            for (long value : new long[]{maximumRecords, maximumBytes, watchEvents,
                    catalogBaselineMaxRecords, catalogBaselineMaxBytes}) {
                writeU64(out, value);
            }
            frame.append(out);
            catalogConfig.append(out);
            out.writeBytes(nativeReleaseSignerSha256);
            out.writeBytes(frameProviderSignerSha256);
            out.writeBytes(bootstrapAuthoritySignerSha256);
            out.writeBytes(catalogConfigSignerSha256);
            initialAuthority.append(out);
        }
    }

    /** Exact canonical pending scope recovery envelope, including its storage checksum. */
    public record Pending(MetaRoute route, LogId created, LogId membership, byte[] groupDescriptorSha256) {
        public Pending {
            Objects.requireNonNull(route);
            Objects.requireNonNull(created);
            Objects.requireNonNull(membership);
            groupDescriptorSha256 = copyDigest(groupDescriptorSha256, "group descriptor");
            if (!Arrays.equals(route.scopeId(), SOURCE_SCOPE.toByteArray())
                    || route.ownerEpoch() != 1 || route.authorityEpoch() != 1
                    || route.directoryRevision() != created.index) {
                throw new IllegalArgumentException("Invalid pending source scope route");
            }
        }

        @Override public byte[] groupDescriptorSha256() { return groupDescriptorSha256.clone(); }

        /** Encode the exact pending recovery record accepted by canonical signing. */
        public byte[] encode() {
            var payload = new ByteArrayOutputStream();
            appendRoute(payload, route);
            created.appendPayload(payload);
            membership.appendPayload(payload);
            payload.writeBytes(groupDescriptorSha256);
            return envelope(KIND_SCOPE_RECOVERY_PENDING, created.index, FEATURE_ROOT_DIRECTORY,
                    payload.toByteArray());
        }
    }

    public record Row(byte[] relativeKey, byte[] value, int cellTag, boolean currentCatalog) {
        public Row {
            relativeKey = relativeKey.clone();
            value = value.clone();
        }

        @Override public byte[] relativeKey() { return relativeKey.clone(); }
        @Override public byte[] value() { return value.clone(); }

        byte[] fullKey() {
            byte[] key = new byte[9 + relativeKey.length];
            key[0] = 1;
            long generation = 1;
            for (int i = 0; i < 8; i++) {
                key[1 + i] = (byte) (generation >>> (U64_TOP_SHIFT - 8 * i));
            }
            System.arraycopy(relativeKey, 0, key, 9, relativeKey.length);
            return key;
        }

        boolean semanticCurrentCatalog() { return currentCatalog; }
    }

    public record RosterSummary(byte[] hash, long records, long bytes, long maxKeyBytes, long maxValueBytes,
            List<Row> rows, byte[] lastRelativeKey) {
        public RosterSummary {
            hash = hash.clone();
            lastRelativeKey = lastRelativeKey.clone();
            rows = List.copyOf(rows);
        }

        @Override public byte[] hash() { return hash.clone(); }
        @Override public byte[] lastRelativeKey() { return lastRelativeKey.clone(); }
    }

    /** Build the canonical ACL authorization revision row for a source bootstrap page. */
    public static Row aclAuthorizationRevision(long revision) {
        if (revision <= 0 || revision > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid authorization revision");
        }
        var payload = new ByteArrayOutputStream();
        payload.write(ACL_REVISION_TAG);
        writeU64(payload, revision);
        byte[] value = envelope(KIND_SOURCE_ACL, 1, FEATURE_SOURCE_PUBLICATION, payload.toByteArray());
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        frame(key, new byte[] {ACL_REVISION_TAG});
        return new Row(key.toByteArray(), value, 1, false);
    }

    /** An active tenant member without implicit catalog privileges. */
    public static Row aclMember(String tenant, String principal) {
        requireText(tenant, "tenant", MAX_NAME_BYTES);
        requireText(principal, "principal", MAX_NAME_BYTES);
        byte[] tenantBytes = utf8(tenant);
        byte[] principalBytes = utf8(principal);
        var payload = new ByteArrayOutputStream();
        payload.write(ACL_MEMBERSHIP_TAG);
        frame(payload, tenantBytes);
        frame(payload, principalBytes);
        frame(payload, utf8("MEMBER"));
        requireAclSize(payload.size());
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        membershipIdentity(key, principalBytes, tenantBytes);
        return new Row(key.toByteArray(), envelope(KIND_SOURCE_ACL, 1, FEATURE_SOURCE_PUBLICATION,
                payload.toByteArray()), 1, false);
    }

    private static void membershipIdentity(ByteArrayOutputStream key, byte[] principal, byte[] tenant) {
        // The empty identity frame selects the principal-first membership index.
        writeU16(key, 0);
        key.write(ACL_MEMBERSHIP_TAG);
        frame(key, principal);
        frame(key, tenant);
    }

    /** The signed query limits bind the admission policy to the tenant roster. */
    public static Row aclTenant(String tenant, boolean active, List<String> allowedCatalogs,
            List<String> allowedSchemas, TenantQueryLimits limits) {
        requireText(tenant, "tenant", MAX_NAME_BYTES);
        Objects.requireNonNull(limits, "limits");
        var payload = new ByteArrayOutputStream();
        payload.write(ACL_TENANT_FIELD_TAG);
        frame(payload, utf8(tenant));
        payload.write(active ? 1 : 0);
        texts(payload, allowedCatalogs);
        texts(payload, allowedSchemas);
        writeU32(payload, limits.maxConcurrentQueries());
        writeU32(payload, limits.maxQueuedQueries());
        writeU64(payload, limits.maxDailyQueryCount());
        writeU64(payload, limits.maxDailyScanBytes());
        requireAclSize(payload.size());
        byte[] value = envelope(KIND_SOURCE_ACL, 1, FEATURE_SOURCE_PUBLICATION, payload.toByteArray());
        var identity = new ByteArrayOutputStream();
        identity.write(ACL_TENANT_FIELD_TAG);
        frame(identity, utf8(tenant));
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        frame(key, identity.toByteArray());
        return new Row(key.toByteArray(), value, 1, false);
    }

    /** A decision for one Iceberg field, including restricted fields in the signed roster. */
    public record ReadColumn(int fieldId, String name, boolean readable, Optional<String> mask) {
        public ReadColumn {
            if (fieldId <= 0) throw new IllegalArgumentException("Invalid Iceberg field ID");
            QualityRuleIntentCodec.identifier(name, MAX_NAME_BYTES);
            if (!readable && mask.isPresent()) throw new IllegalArgumentException("Mask on a denied Iceberg field");
            mask.ifPresent(SourceBootstrapCodec::policyText);
        }
    }

    /** Full set of directly assigned roles in the same authorization revision. */
    public record ReadSubject(String principal, long authorizationRevision, List<String> directRoles) {
        public ReadSubject {
            policyName(principal);
            directRoles = List.copyOf(directRoles);
            if (authorizationRevision <= 0 || directRoles.isEmpty() || directRoles.size() > MAX_TEXT_ITEMS) {
                throw new IllegalArgumentException("Invalid Iceberg read subject");
            }
            byte[] previous = null;
            for (String role : directRoles) {
                byte[] next = policyName(role);
                requireNameOrder(previous, next);
                previous = next;
            }
        }
    }

    public enum ReadMemberKind {
        MANIFEST_LIST(1), MANIFEST(2), DATA(3), DELETE(4);

        final int tag;

        ReadMemberKind(int tag) {
            this.tag = tag;
        }

        static ReadMemberKind fromTag(int tag) {
            for (ReadMemberKind kind : values()) {
                if (kind.tag == tag) return kind;
            }
            throw new IllegalArgumentException("Unknown signed Iceberg member role");
        }
    }

    public record ReadMember(ReadMemberKind kind, TransferObject object) {
        public ReadMember {
            Objects.requireNonNull(kind);
            if (object.contentSha256().equals(ZERO_DIGEST)) throw new IllegalArgumentException("Missing member digest");
        }
    }

    /** A metadata-only declaration is explicit and conveys no file membership. */
    public record ReadSnapshot(long headRevision, String metadataLocation, long snapshotId, TransferObject metadata,
            List<ReadMember> members) {
        public ReadSnapshot {
            var revision = metadata.revision();
            if (headRevision <= 0 || snapshotId <= 0
                    || !revision.matchesLocation(metadataLocation, revision.sizeBytes())
                    || java.net.URI.create(metadataLocation).getHost().length() > MAX_OBJECT_HOST_BYTES
                    || revision.scopeSha256().equals(ZERO_DIGEST) || metadata.contentSha256().equals(ZERO_DIGEST)) {
                throw new IllegalArgumentException("Invalid Iceberg read snapshot");
            }
            members = List.copyOf(members);
            IcebergReadRoster.validate(metadata, members);
        }

        private void append(ByteArrayOutputStream payload) {
            writeU64(payload, headRevision);
            frame(payload, utf8(metadataLocation));
            writeU64(payload, snapshotId);
            try (var output = new DataOutputStream(payload)) {
                metadata.encodeTo(output);
                IcebergReadRoster.write(output, members);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        @Override public String toString() { return "ReadSnapshot[REDACTED]"; }
    }

    /** Signed permission for the first UUID occupying one future generated table name. */
    public static Row aclGeneratedWrite(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, String declarationSha256, ReadSubject subject,
            Optional<String> rowFilter, List<ReadColumn> columns) {
        columns = List.copyOf(columns);
        if (catalogRevision <= 0 || declarationSha256.equals(ZERO_DIGEST) || columns.isEmpty()
                || columns.size() > MAX_READ_COLUMNS) {
            throw new IllegalArgumentException("Invalid generated write policy");
        }
        var payload = new ByteArrayOutputStream();
        payload.write(ACL_GENERATED_WRITE_TAG);
        for (String value : List.of(tenant, catalog, schema, table, catalogIncarnation)) {
            frame(payload, policyName(value));
        }
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        frame(key, payload.toByteArray());
        writeU64(payload, catalogRevision);
        payload.writeBytes(SourceCatalogIntentCodec.digestBytes(declarationSha256));
        frame(payload, utf8(subject.principal()));
        writeU64(payload, subject.authorizationRevision());
        texts(payload, subject.directRoles());
        writeExpression(payload, rowFilter);
        writeReadColumns(payload, columns);
        payload.write(0); // Only MetaServer can consume the slot during CREATE.
        byte[] value = envelope(KIND_SOURCE_ACL, 1, FEATURE_SOURCE_PUBLICATION, payload.toByteArray());
        return new Row(key.toByteArray(), value, 1, false);
    }

    /** Additional restrictions on current role grants bound to the exact Iceberg metadata file. */
    public static Row aclIcebergRead(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, UUID tableUuid, ReadSubject subject, ReadSnapshot snapshot,
            Optional<String> rowFilter, List<ReadColumn> columns) {
        columns = List.copyOf(columns);
        if (tableUuid.equals(new UUID(0, 0)) || columns.isEmpty() || columns.size() > MAX_READ_COLUMNS) {
            throw new IllegalArgumentException("Invalid Iceberg read policy");
        }
        var payload = new ByteArrayOutputStream();
        payload.write(ACL_ICEBERG_READ_TAG);
        for (String value : List.of(tenant, catalog, schema, table, catalogIncarnation)) {
            frame(payload, policyName(value));
        }
        writeU64(payload, tableUuid.getMostSignificantBits());
        writeU64(payload, tableUuid.getLeastSignificantBits());
        frame(payload, utf8(subject.principal()));
        writeU64(payload, subject.authorizationRevision());
        texts(payload, subject.directRoles());
        snapshot.append(payload);
        writeExpression(payload, rowFilter);
        writeReadColumns(payload, columns);
        byte[] value = envelope(KIND_SOURCE_ACL, 1, FEATURE_SOURCE_PUBLICATION, payload.toByteArray());
        var identity = new ByteArrayOutputStream();
        identity.write(ACL_ICEBERG_READ_TAG);
        frame(identity, utf8(tenant));
        writeU64(identity, tableUuid.getMostSignificantBits());
        writeU64(identity, tableUuid.getLeastSignificantBits());
        frame(identity, utf8(subject.principal()));
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        frame(key, identity.toByteArray());
        return new Row(key.toByteArray(), value, 1, false);
    }

    private static void writeReadColumns(ByteArrayOutputStream payload, List<ReadColumn> columns) {
        writeU16(payload, columns.size());
        var names = new HashSet<String>();
        int previous = 0;
        for (ReadColumn column : columns) {
            if (column.fieldId() <= previous || !names.add(column.name().toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException("Duplicate or unordered Iceberg fields");
            }
            previous = column.fieldId();
            writeU32(payload, previous);
            frame(payload, utf8(column.name()));
            payload.write(column.readable() ? 1 : 0);
            writeExpression(payload, column.mask());
            requireAclSize(payload.size());
        }
    }

    private static byte[] policyName(String value) {
        if ("*".equals(value)) throw new IllegalArgumentException("Wildcard in Iceberg read policy");
        return policyText(value);
    }

    static byte[] policyText(String value) {
        try {
            return SourceCatalogIntentCodec.utf8(value, MAX_NAME_BYTES);
        } catch (IOException failure) {
            throw new IllegalArgumentException("Invalid Iceberg read policy UTF-8", failure);
        }
    }

    private static void writeExpression(ByteArrayOutputStream payload, Optional<String> value) {
        payload.write(value.isPresent() ? 1 : 0);
        value.ifPresent(expression -> frame(payload, policyText(expression)));
    }

    /** Build the canonical per-tenant SQL session roster row for a source bootstrap page. */
    public static Row sessionTenantRoster(String tenant) {
        requireText(tenant, "tenant", MAX_NAME_BYTES);
        byte[] commitment = tenantRosterCommitment(tenant);
        var payload = new ByteArrayOutputStream();
        payload.write(SESSION_ROSTER_FIELD_TAG);
        payload.writeBytes(commitment);
        writeU16(payload, 0);
        byte[] value = envelope(KIND_SOURCE_SQL_SESSION, 1, FEATURE_SOURCE_PUBLICATION, payload.toByteArray());
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {SESSION_ROSTER_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        frame(key, new byte[] {SESSION_ROSTER_FIELD_TAG});
        frame(key, commitment);
        return new Row(key.toByteArray(), value, SESSION_ROSTER_FIELD_TAG, false);
    }

    /** Validate and hash the complete canonical initial source roster. */
    public static RosterSummary rosterSummary(List<Row> input) {
        return rosterSummary(input, null);
    }

    private static RosterSummary rosterSummary(List<Row> input, SourcePolicy policy) {
        Objects.requireNonNull(input);
        if (input.isEmpty() || input.size() > MAX_BOOTSTRAP_ROWS) {
            throw new IllegalArgumentException("Invalid bootstrap page row count");
        }
        List<Row> rows = new ArrayList<>(input);
        if (rows.isEmpty() || rows.size() > MAX_BOOTSTRAP_ROWS) {
            throw new IllegalArgumentException("Invalid bootstrap page row count");
        }
        if (policy != null) policy.initialAuthority.requirePageSize(rows.size());
        rows.sort(Comparator.comparing(row -> row.relativeKey, Arrays::compareUnsigned));
        for (int i = 1; i < rows.size(); i++) {
            if (Arrays.equals(rows.get(i - 1).relativeKey, rows.get(i).relativeKey)) {
                throw new IllegalArgumentException("Duplicate source bootstrap relative key");
            }
        }
        var digest = sha256Digest();
        digest.update(ROSTER_DOMAIN);
        var tenants = sha256Digest();
        tenants.update(IMMUTABLE_TENANTS_DOMAIN);
        long bytes = 0;
        long maxKey = 0;
        long maxValue = 0;
        var history = new SourceBootstrapHistory();
        var revisions = new HashMap<ByteString, ByteString>();
        var current = new ArrayList<CatalogCellVerifier.BootstrapCatalog>();
        for (Row row : rows) {
            byte[] relative = row.relativeKey;
            byte[] raw = row.value;
            if (row.cellTag == CATALOG_CELL_TAG) {
                var descriptor = CatalogCellVerifier.bootstrap(ByteString.copyFrom(relative), ByteString.copyFrom(raw));
                if (descriptor.current() != row.currentCatalog) {
                    throw new IllegalArgumentException("Bootstrap catalog row kind mismatch");
                }
                if (policy != null) requireProvider(descriptor, policy.catalogConfig);
                if (descriptor.current()) current.add(descriptor);
                else revisions.put(descriptor.revisionKey(), descriptor.commitment());
            } else {
                if (row.cellTag == 2 || row.cellTag == 5) {
                    history.add(relative, raw, row.cellTag, row.currentCatalog);
                } else {
                    checkReadableRow(row);
                }
            }
            appendRosterRow(digest, relative, raw);
            if (relative[0] == ACL_TAG && raw[PAYLOAD_LENGTH_OFFSET + Integer.BYTES] == ACL_TENANT_FIELD_TAG) {
                appendRosterRow(tenants, relative, raw);
            }
            bytes += 9L + relative.length + raw.length;
            maxKey = Math.max(maxKey, 9L + relative.length);
            maxValue = Math.max(maxValue, raw.length);
        }
        // Partial pages may have a matching immutable revision on a later page.
        boolean complete = policy == null || policy.initialAuthority.pages == 1;
        for (var descriptor : current) {
            ByteString revision = revisions.get(descriptor.revisionKey());
            if ((complete || revision != null) && !descriptor.commitment().equals(revision)) {
                throw new IllegalArgumentException("Missing or inconsistent immutable catalog revision");
            }
        }
        history.requireComplete(rows, current, complete);
        digest.update(u64(rows.size()));
        digest.update(u64(bytes));
        // Bind the complete original import and the immutable subset to a single
        // signed root, including the case where that subset is empty.
        var root = sha256Digest();
        root.update(ROSTER_ROOT_DOMAIN);
        root.update(digest.digest());
        root.update(tenants.digest());
        return new RosterSummary(root.digest(), rows.size(), bytes, maxKey, maxValue, rows,
                rows.get(rows.size() - 1).relativeKey());
    }

    private static void appendRosterRow(MessageDigest digest, byte[] relative, byte[] raw) {
        digest.update(u32(relative.length));
        digest.update(relative);
        int end = raw.length - ROW_CHECKSUM_BYTES;
        digest.update(u32(end - ROW_TRAILING_RECORD_BYTES));
        digest.update(raw, 0, HEADER_FEATURES_END);
        digest.update(raw, PAYLOAD_LENGTH_OFFSET, end - PAYLOAD_LENGTH_OFFSET);
    }

    private static void requireProvider(CatalogCellVerifier.BootstrapCatalog descriptor, CatalogConfigPolicy policy) {
        var config = descriptor.config().revision();
        String key = policy.keyPrefix + "/" + hex(sha256(utf8(descriptor.name()))) + "/"
                + hex(sha256(utf8(descriptor.incarnation()))) + "/" + descriptor.revision() + "/"
                + descriptor.config().contentSha256() + ".json";
        if (ImmutableRootRefCodec.provider(config.provider()) != policy.provider
                || !hex(policy.scopeSha256).equals(config.scopeSha256()) || !key.equals(config.objectKey())) {
            throw new IllegalArgumentException("Bootstrap catalog configuration differs from provider policy");
        }
    }

    private static void checkReadableRow(Row row) {
        byte[] raw = row.value;
        byte[] relative = row.relativeKey;
        if (relative.length < 3 || raw.length < ROW_ENVELOPE_BYTES) {
            throw new IllegalArgumentException("Malformed source row");
        }
        int kind = ((raw[0] & BYTE_MASK) << 8) | (raw[1] & BYTE_MASK);
        int expectedKind = switch (relative[0]) {
            case ACL_TAG -> KIND_SOURCE_ACL;
            case SESSION_ROSTER_TAG -> KIND_SOURCE_SQL_SESSION;
            default -> throw new IllegalArgumentException("Unsupported source bootstrap row tag");
        };
        long features = readU64(raw, FEATURE_OFFSET);
        long revision = readU64(raw, REVISION_OFFSET);
        int len = (int) readU32(raw, PAYLOAD_LENGTH_OFFSET);
        int expectedTag = relative[0] == ACL_TAG ? 1 : SESSION_ROSTER_FIELD_TAG;
        if (row.currentCatalog || row.cellTag != expectedTag || raw[2] != 0 || raw[3] != 0
                || kind != expectedKind || features != FEATURE_SOURCE_PUBLICATION || revision != 1
                || len != raw.length - ROW_ENVELOPE_BYTES) {
            throw new IllegalArgumentException("Malformed source bootstrap row envelope");
        }
        byte[] checksum = sha256(Arrays.copyOfRange(concat(STORAGE_DOMAIN, raw, raw.length - ROW_CHECKSUM_BYTES), 0,
                STORAGE_DOMAIN.length + raw.length - ROW_CHECKSUM_BYTES));
        if (!MessageDigest.isEqual(checksum, Arrays.copyOfRange(raw, raw.length - ROW_CHECKSUM_BYTES,
                raw.length))) {
            throw new IllegalArgumentException("Source bootstrap row checksum differs");
        }
        if (relative[1] != 1 || len <= 0) {
            throw new IllegalArgumentException("Malformed source row relative key");
        }
        if (expectedKind == KIND_SOURCE_ACL) {
            requireAclSize(len);
            requireAclIdentity(relative, raw, len);
        }
    }

    /** Match the physical key to the logical ACL identity encoded by the original cell. */
    private static void requireAclIdentity(byte[] relative, byte[] raw, int length) {
        int start = PAYLOAD_LENGTH_OFFSET + Integer.BYTES;
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        try (var in = new DataInputStream(new ByteArrayInputStream(raw, start, length))) {
            int tag = in.readUnsignedByte();
            if (tag == ACL_ICEBERG_READ_TAG || tag == ACL_GENERATED_WRITE_TAG) {
                Row original = readIcebergPolicy(in, tag == ACL_GENERATED_WRITE_TAG);
                if (in.read() != -1 || !Arrays.equals(relative, original.relativeKey)
                        || !Arrays.equals(raw, original.value)) {
                    throw new IllegalArgumentException("Iceberg read policy differs from original");
                }
                return;
            }
            if (tag == ACL_MEMBERSHIP_TAG) {
                byte[] tenant = aclIdentityText(in);
                byte[] principal = aclIdentityText(in);
                aclIdentityText(in);
                if (in.read() != -1) throw new IllegalArgumentException("Trailing ACL membership bytes");
                membershipIdentity(key, principal, tenant);
            } else {
                var identity = new ByteArrayOutputStream();
                identity.write(tag);
                switch (tag) {
                    case ACL_TENANT_FIELD_TAG -> {
                        frame(identity, aclIdentityText(in));
                        requireTenantFields(in);
                    }
                    case 3, 4 -> frame(identity, aclIdentityText(in));
                    case 5 -> {
                        long parent = in.readLong();
                        if (parent <= 0) throw new IllegalArgumentException("Invalid grant parent");
                        writeU64(identity, parent);
                    }
                    case ACL_REVISION_TAG -> {
                        if (in.readLong() <= 0 || in.read() != -1) {
                            throw new IllegalArgumentException("Invalid ACL revision");
                        }
                    }
                    default -> throw new IllegalArgumentException("Unsupported ACL bootstrap identity");
                }
                frame(key, identity.toByteArray());
            }
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Truncated ACL bootstrap identity", malformed);
        }
        if (!Arrays.equals(relative, key.toByteArray())) {
            throw new IllegalArgumentException("ACL bootstrap key differs from original identity");
        }
    }

    private static Row readIcebergPolicy(DataInputStream in, boolean write) throws IOException {
        String tenant = CatalogCellVerifier.text(in);
        String catalog = CatalogCellVerifier.text(in);
        String schema = CatalogCellVerifier.text(in);
        String table = CatalogCellVerifier.text(in);
        String incarnation = CatalogCellVerifier.text(in);
        UUID tableUuid = write ? null : new UUID(in.readLong(), in.readLong());
        long catalogRevision = write ? in.readLong() : 0;
        String declaration = write ? java.util.HexFormat.of().formatHex(in.readNBytes(32)) : null;
        String principal = CatalogCellVerifier.text(in);
        long revision = in.readLong();
        int roleCount = in.readUnsignedShort();
        if (roleCount > MAX_TEXT_ITEMS) throw new IllegalArgumentException("Oversized Iceberg role roster");
        var roles = new ArrayList<String>(roleCount);
        for (int i = 0; i < roleCount; i++) roles.add(CatalogCellVerifier.text(in));
        var subject = new ReadSubject(principal, revision, roles);
        var snapshot = write ? null : new ReadSnapshot(in.readLong(), CatalogCellVerifier.text(in), in.readLong(),
                TransferObject.read(in), IcebergReadRoster.read(in));
        Optional<String> filter = readExpression(in);
        int count = in.readUnsignedShort();
        if (count > MAX_READ_COLUMNS) throw new IllegalArgumentException("Oversized Iceberg column roster");
        var columns = new ArrayList<ReadColumn>(count);
        for (int i = 0; i < count; i++) {
            columns.add(new ReadColumn(in.readInt(), CatalogCellVerifier.text(in), in.readBoolean(),
                    readExpression(in)));
        }
        if (write) {
            if (in.readUnsignedByte() != 0) throw new IllegalArgumentException("Preclaimed generated write policy");
            return aclGeneratedWrite(tenant, catalog, schema, table, incarnation, catalogRevision, declaration,
                    subject, filter, columns);
        }
        return aclIcebergRead(tenant, catalog, schema, table, incarnation, tableUuid, subject, snapshot,
                filter, columns);
    }

    private static Optional<String> readExpression(DataInputStream in) throws IOException {
        return in.readBoolean() ? Optional.of(CatalogCellVerifier.text(in)) : Optional.empty();
    }

    private static void requireAclSize(int length) {
        if (length > MAX_ACL_PAYLOAD_BYTES) throw new IllegalArgumentException("Oversized ACL payload");
    }

    private static void requireTenantFields(DataInputStream in) throws IOException {
        if (in.readUnsignedByte() > 1) throw new IllegalArgumentException("Invalid tenant active flag");
        requireTenantNames(in);
        requireTenantNames(in);
        readQueryLimits(in);
        if (in.read() != -1) throw new IllegalArgumentException("Trailing tenant ACL bytes");
    }

    private static TenantQueryLimits readQueryLimits(DataInputStream in) throws IOException {
        return new TenantQueryLimits(in.readInt(), in.readInt(), in.readLong(), in.readLong());
    }

    private static void requireTenantNames(DataInputStream in) throws IOException {
        int count = in.readUnsignedShort();
        if (count > MAX_TEXT_ITEMS) throw new IllegalArgumentException("Invalid text roster");
        byte[] previous = null;
        for (int i = 0; i < count; i++) {
            byte[] next = aclIdentityText(in);
            requireNameOrder(previous, next);
            previous = next;
        }
    }

    private static byte[] aclIdentityText(DataInputStream input) throws IOException {
        byte[] bytes = utf8(CatalogCellVerifier.text(input));
        if (bytes.length > MAX_NAME_BYTES) throw new IllegalArgumentException("Oversized ACL identity");
        return bytes;
    }

    /** Encode the complete domain-separated signed body for one bootstrap page. */
    public static byte[] pageSignedBody(Pending pending, SourcePolicy policy, InitialAuthority authority,
            int ordinal, List<Row> rows) {
        Objects.requireNonNull(pending);
        Objects.requireNonNull(policy);
        Objects.requireNonNull(authority);
        if (rows.isEmpty() || rows.size() > MAX_BOOTSTRAP_ROWS) {
            throw new IllegalArgumentException("Invalid source bootstrap page position");
        }
        requireOriginalAuthority(policy, authority);
        var out = new ByteArrayOutputStream();
        out.writeBytes(PAGE_DOMAIN);
        appendPageHeader(out, pending, policy, ordinal);
        RosterSummary summary = rosterSummary(rows, policy);
        if (authority.pages == 1) {
            if (!MessageDigest.isEqual(summary.hash(), policy.initialAuthority.semanticRosterSha256)
                    || summary.bytes() != policy.initialAuthority.bytes
                    || summary.maxKeyBytes() != policy.initialAuthority.maxKeyBytes
                    || summary.maxValueBytes() != policy.initialAuthority.maxValueBytes) {
                throw new IllegalArgumentException("Bootstrap rows differ from exact initial authority");
            }
        }
        appendRows(out, summary.rows());
        return out.toByteArray();
    }

    /** Encode the canonical page wire artifact with the exact signer key and signature. */
    public static byte[] encodePage(Pending pending, SourcePolicy policy, InitialAuthority authority,
            int ordinal, List<Row> rows, byte[] signerPublicKey, byte[] signature) {
        signerPublicKey = copyDigest(signerPublicKey, "page signer key");
        signature = copySignature(signature);
        byte[] body = pageSignedBody(pending, policy, authority, ordinal, rows);
        return signedArtifact(body, PAGE_DOMAIN.length, signerPublicKey, signature);
    }

    /** Compute the stable operation ID for a page import at its exact ordinal. */
    public static byte[] pageOperationId(Pending pending, SourcePolicy policy, int ordinal) {
        var out = new ByteArrayOutputStream();
        out.writeBytes(PAGE_OP_DOMAIN);
        frame(out, pending.encode());
        out.writeBytes(policy.commitment());
        writeU32(out, ordinal);
        return sha256(out.toByteArray());
    }

    private static void appendPageHeader(ByteArrayOutputStream out, Pending pending, SourcePolicy policy, int ordinal) {
        if (ordinal < 0 || ordinal >= policy.initialAuthority.pages) {
            throw new IllegalArgumentException("Invalid source bootstrap ordinal");
        }
        frame(out, pending.encode());
        appendAuthority(out, policy);
        writeU32(out, ordinal);
    }

    private static void appendAuthority(ByteArrayOutputStream out, SourcePolicy policy) {
        out.writeBytes(policy.commitment());
        policy.initialAuthority.append(out);
    }

    private static void appendRows(ByteArrayOutputStream out, List<Row> rows) {
        writeU16(out, rows.size());
        for (Row row : rows) {
            // Rust charges the signing domain, each tagged u32 frame and the detached key/signature.
            int remaining = MAX_PAGE_BYTES - SIGNER_AND_SIGNATURE_BYTES - out.size();
            if (row.value.length > remaining - ROW_FRAME_BYTES) {
                throw new IllegalArgumentException("Source bootstrap page exceeds signing limit");
            }
            out.write(row.cellTag);
            writeU32(out, row.value.length);
            out.writeBytes(row.value);
        }
    }

    private static void appendEvidenceObservation(ByteArrayOutputStream out, Pending pending, LogId observedCut,
            SourcePolicy policy) {
        if (!MetaWireCodec.covers(pending.created.wire(), observedCut.wire())) {
            throw new IllegalArgumentException("Evidence cut does not cover pending creation");
        }
        observedCut.appendPayload(out);
        appendAuthority(out, policy);
    }

    /** Encode the complete domain-separated signed body of the source readback evidence. */
    public static byte[] evidenceSignedBody(Pending pending, LogId observedCut, SourcePolicy policy,
            InitialAuthority authority) {
        Objects.requireNonNull(pending);
        Objects.requireNonNull(observedCut);
        Objects.requireNonNull(policy);
        Objects.requireNonNull(authority);
        requireOriginalAuthority(policy, authority);
        var out = new ByteArrayOutputStream();
        out.writeBytes(EVIDENCE_DOMAIN);
        frame(out, pending.encode());
        appendEvidenceObservation(out, pending, observedCut, policy);
        if (out.size() - EVIDENCE_DOMAIN.length > MAX_EVIDENCE_BYTES - SIGNER_AND_SIGNATURE_BYTES) {
            throw new IllegalArgumentException("Source bootstrap evidence exceeds wire limit");
        }
        return out.toByteArray();
    }

    /** Encode the canonical evidence wire artifact with the exact signer key and signature. */
    public static byte[] encodeEvidence(Pending pending, LogId observedCut, SourcePolicy policy,
            InitialAuthority authority, byte[] signerPublicKey, byte[] signature) {
        signerPublicKey = copyDigest(signerPublicKey, "evidence signer key");
        signature = copySignature(signature);
        byte[] body = evidenceSignedBody(pending, observedCut, policy, authority);
        return signedArtifact(body, EVIDENCE_DOMAIN.length, signerPublicKey, signature);
    }

    private static void requireOriginalAuthority(SourcePolicy policy, InitialAuthority authority) {
        if (policy.initialAuthority == authority) return;
        // Java record equality compares array references. Rust binds the complete canonical authority.
        var expected = new ByteArrayOutputStream();
        var actual = new ByteArrayOutputStream();
        policy.initialAuthority.append(expected);
        authority.append(actual);
        if (!MessageDigest.isEqual(expected.toByteArray(), actual.toByteArray())) {
            throw new IllegalArgumentException("Bootstrap authority differs from scope policy");
        }
    }

    private static byte[] copySignature(byte[] signature) {
        if (signature == null || signature.length != ZERO_SIGNATURE.length) {
            throw new IllegalArgumentException("Invalid detached signature");
        }
        byte[] copy = signature.clone();
        rejectZeroSignature(copy);
        return copy;
    }

    private static void rejectZeroSignature(byte[] signature) {
        if (MessageDigest.isEqual(signature, ZERO_SIGNATURE)) {
            throw new IllegalArgumentException("Zero detached signature");
        }
    }

    private static byte[] signedArtifact(byte[] body, int domainLength, byte[] signer, byte[] signature) {
        // The domain participates in signing only. Emit the exact validated fields once.
        int fields = body.length - domainLength;
        byte[] artifact = new byte[fields + signer.length + signature.length];
        System.arraycopy(body, domainLength, artifact, 0, fields);
        System.arraycopy(signer, 0, artifact, fields, signer.length);
        System.arraycopy(signature, 0, artifact, fields + signer.length, signature.length);
        return artifact;
    }

    /** Compute the stable operation ID completing the initial source bootstrap. */
    public static byte[] evidenceOperationId(Pending pending, SourcePolicy policy) {
        var out = new ByteArrayOutputStream();
        out.writeBytes(COMPLETE_OP_DOMAIN);
        frame(out, pending.encode());
        out.writeBytes(policy.commitment());
        return sha256(out.toByteArray());
    }

    /** Compute the stable root intent digest for one signed source bootstrap import or completion. */
    public static byte[] bootstrapIntentDigest(byte[] administratorCertificate, long administratorRevision,
            Instant deadline, MetaRoute targetRoute, boolean importPage, byte[] signedArtifact) {
        return bootstrapWireDigest(administratorCertificate, administratorRevision, deadline, targetRoute,
                importPage, copyArtifact(importPage, signedArtifact));
    }

    // The server derives the operation ID from the signed artifact. Match the
    // exact original fields before sending either a mutation or a status read.
    // Rust still authenticates the signature and validates the selected rows.
    static ByteString boundPage(Pending pending, SourcePolicy policy, int ordinal, byte[] signedPage) {
        ByteString page = copyArtifact(true, signedPage);
        var header = new ByteArrayOutputStream();
        appendPageHeader(header, pending, policy, ordinal);
        requireBinding(page, header, policy);
        int fields = page.size() - SIGNER_AND_SIGNATURE_BYTES;
        if (fields - header.size() < Short.BYTES) {
            throw new IllegalArgumentException("Missing signed source bootstrap rows");
        }
        int count = Short.toUnsignedInt(page.asReadOnlyByteBuffer().getShort(header.size()));
        if (count == 0 || count > MAX_BOOTSTRAP_ROWS
                || fields - header.size() - Short.BYTES < count * (ROW_FRAME_BYTES + ROW_ENVELOPE_BYTES)) {
            throw new IllegalArgumentException("Invalid signed source bootstrap row count");
        }
        return page;
    }

    static ByteString boundEvidence(Pending pending, SourcePolicy policy, byte[] signedEvidence) {
        ByteString evidence = copyArtifact(false, signedEvidence);
        var fields = new ByteArrayOutputStream();
        frame(fields, pending.encode());
        if (evidence.size() - SIGNER_AND_SIGNATURE_BYTES - fields.size() < 3 * Long.BYTES) {
            throw new IllegalArgumentException("Missing signed source bootstrap observation");
        }
        var input = evidence.asReadOnlyByteBuffer().position(fields.size());
        var cut = new LogId(input.getLong(), input.getLong(), input.getLong());
        appendEvidenceObservation(fields, pending, cut, policy);
        if (evidence.size() - SIGNER_AND_SIGNATURE_BYTES != fields.size()) {
            throw new IllegalArgumentException("Invalid signed source bootstrap evidence size");
        }
        requireBinding(evidence, fields, policy);
        return evidence;
    }

    private static void requireBinding(ByteString artifact, ByteArrayOutputStream expected, SourcePolicy policy) {
        int keyStart = artifact.size() - SIGNER_AND_SIGNATURE_BYTES;
        if (keyStart < expected.size() || !artifact.startsWith(ByteString.copyFrom(expected.toByteArray()))) {
            throw new IllegalArgumentException("Signed source bootstrap fields differ from the requested operation");
        }
        if (!MessageDigest.isEqual(sha256(artifactSigner(artifact)), policy.bootstrapAuthoritySignerSha256)) {
            throw new IllegalArgumentException("Signed source bootstrap key differs from policy");
        }
    }

    private static byte[] artifactSigner(ByteString artifact) {
        return artifact.substring(artifact.size() - SIGNER_AND_SIGNATURE_BYTES,
                artifact.size() - ZERO_SIGNATURE.length).toByteArray();
    }

    private static ByteString copyArtifact(boolean importPage, byte[] artifact) {
        requireArtifactSize(importPage, artifact == null ? 0 : artifact.length);
        return ByteString.copyFrom(artifact);
    }

    private static void requireArtifactSize(boolean importPage, int size) {
        // Only page signing charges the domain. Evidence is bounded by its encoded wire length.
        int limit = importPage ? MAX_PAGE_BYTES - PAGE_DOMAIN.length : MAX_EVIDENCE_BYTES;
        if (size <= SIGNER_AND_SIGNATURE_BYTES || size > limit) {
            throw new IllegalArgumentException("Invalid signed source bootstrap artifact size");
        }
    }

    static byte[] bootstrapWireDigest(byte[] administratorCertificate, long administratorRevision,
            Instant deadline, MetaRoute targetRoute, boolean importPage, ByteString signedArtifact) {
        administratorCertificate = copyDigest(administratorCertificate, "administrator certificate");
        if (administratorRevision <= 0) {
            throw new IllegalArgumentException("Invalid administrator revision");
        }
        Objects.requireNonNull(deadline);
        Objects.requireNonNull(targetRoute);
        if (!Arrays.equals(targetRoute.scopeId(), SOURCE_SCOPE.toByteArray())) {
            throw new IllegalArgumentException("Bootstrap target is not the source publication scope");
        }
        requireArtifactSize(importPage, signedArtifact.size());
        int signatureStart = signedArtifact.size() - ZERO_SIGNATURE.length;
        SourceAuthorityChecks.requireNonzeroDigest(artifactSigner(signedArtifact), "bootstrap signer key");
        rejectZeroSignature(signedArtifact.substring(signatureStart).toByteArray());
        var out = new ByteArrayOutputStream();
        out.writeBytes(BOOTSTRAP_INTENT_DOMAIN);
        out.writeBytes(administratorCertificate);
        writeU64(out, administratorRevision);
        appendInstant(out, deadline);
        appendRoute(out, targetRoute);
        writeU32(out, 1 + Integer.BYTES + signedArtifact.size());
        out.write(importPage ? 1 : 2);
        writeU32(out, signedArtifact.size());
        var digest = sha256Digest();
        digest.update(out.toByteArray());
        digest.update(signedArtifact.asReadOnlyByteBuffer());
        return digest.digest();
    }

    /** Exact canonical body of the independently signed catalog-config release role. */
    public static byte[] catalogConfigAcceptanceBody(SourcePolicy policy) {
        Objects.requireNonNull(policy);
        String cohort = "META_CATALOG_CONFIG_V17:" + hex(policy.catalogConfig.commitment());
        var out = new ByteArrayOutputStream();
        for (String value : new String[]{"pangrova-independent-role-acceptance-v1",
                "META_CATALOG_CONFIG_PROVIDER", "e".repeat(FIXTURE_SIGNER_BYTES), "fixture", "osx-aarch_64",
                "49", "1"}) {
            frame(out, ascii(value));
        }
        for (byte[] hash : new byte[][]{fill(1), fill(2), fill(3), fill(4)}) {
            frame(out, ascii(hex(hash)));
        }
        frame(out, ascii("fixture-role"));
        frame(out, ascii(hex(fill(9))));
        writeU32(out, 1);
        frame(out, ascii(cohort));
        return out.toByteArray();
    }

    static void requireCatalogInputs(byte[] operationId, byte[] signer, byte[] acceptanceBody, byte[] signature) {
        if (operationId == null || operationId.length == 0 || operationId.length > MAX_ID
                || signer == null || signer.length != 32 || acceptanceBody == null || acceptanceBody.length == 0
                || acceptanceBody.length > MAX_ROLE_BODY
                || signature == null || signature.length != ZERO_SIGNATURE.length) {
            throw new IllegalArgumentException("Invalid catalog config qualification inputs");
        }
    }

    /** Compute the stable intent digest for one catalog-config qualification install. */
    public static byte[] catalogConfigIntentDigest(MetaRoute targetRoute, byte[] operationId, Instant deadline,
            SourcePolicy policy, byte[] administratorCertificate, long administratorRevision,
            byte[] signerPublicKey, byte[] acceptanceBody, byte[] signature) {
        Objects.requireNonNull(policy);
        Objects.requireNonNull(targetRoute);
        requireCatalogInputs(operationId, signerPublicKey, acceptanceBody, signature);
        Objects.requireNonNull(deadline);
        administratorCertificate = copyDigest(administratorCertificate, "administrator certificate");
        signerPublicKey = copyDigest(signerPublicKey, "catalog signer key");
        signature = copySignature(signature);
        if (administratorRevision <= 0) {
            throw new IllegalArgumentException("Invalid catalog config qualification identity");
        }
        var out = new ByteArrayOutputStream();
        out.writeBytes(SOURCE_INTENT_DOMAIN);
        frame(out, targetRoute.scopeId());
        frame(out, operationId);
        appendInstant(out, deadline);
        out.write(CATALOG_POLICY_TAG);
        out.write(2);
        out.writeBytes(policy.commitment());
        out.writeBytes(administratorCertificate);
        writeU64(out, administratorRevision);
        out.writeBytes(signerPublicKey);
        frame(out, acceptanceBody);
        out.writeBytes(signature);
        return sha256(out.toByteArray());
    }

    static byte[] tenantRosterCommitment(String tenant) {
        var out = new ByteArrayOutputStream();
        out.writeBytes(TENANT_ROSTER_DOMAIN);
        frame(out, utf8(tenant));
        return sha256(out.toByteArray());
    }

    /** Encode a historical connector deployment against its exact original config object.
     * The caller must still sign and qualify the complete historical roster. */
    static Row catalogRow(Row selected, SourceCatalogIntentCodec.CatalogProjection projection,
            TransferObject config, byte[] fingerprint, byte[] verifiedReceipt) {
        if (selected.cellTag() != CATALOG_CELL_TAG || projection.nativeFormatOwner().isPresent()) {
            throw new IllegalArgumentException("Expected an original connector descriptor");
        }
        byte[] body = SourceCatalogIntentCodec.encode(out -> {
            out.writeByte(selected.currentCatalog() ? 1 : 2);
            SourceCatalogIntentCodec.writeProjection(out, projection);
            config.encodeTo(out);
            out.write(copyDigest(fingerprint, "configuration fingerprint"));
            out.write(copyDigest(verifiedReceipt, "verified config receipt"));
        });
        var raw = envelope(CatalogCellVerifier.SOURCE_CATALOG_KIND, 1, FEATURE_SOURCE_PUBLICATION, body);
        CatalogCellVerifier.bootstrap(ByteString.copyFrom(selected.relativeKey()), ByteString.copyFrom(raw));
        return new Row(selected.relativeKey(), raw, CATALOG_CELL_TAG, selected.currentCatalog());
    }

    private static byte[] envelope(int kind, long revision, long features, byte[] payload) {
        var out = new ByteArrayOutputStream();
        writeU16(out, kind);
        writeU16(out, 0);
        writeU64(out, features);
        writeU64(out, revision);
        writeU32(out, payload.length);
        out.writeBytes(payload);
        byte[] body = out.toByteArray();
        var digest = sha256Digest();
        digest.update(STORAGE_DOMAIN);
        digest.update(body);
        out.writeBytes(digest.digest());
        return out.toByteArray();
    }

    private static void appendRoute(ByteArrayOutputStream out, MetaRoute route) {
        frame(out, route.clusterIncarnation());
        frame(out, route.groupId());
        frame(out, route.scopeId());
        writeU64(out, route.ownerEpoch());
        writeU64(out, route.directoryRevision());
        writeU64(out, route.authorityEpoch());
    }

    private static void appendInstant(ByteArrayOutputStream out, Instant instant) {
        writeU64(out, instant.getEpochSecond());
        writeU32(out, instant.getNano());
    }

    private static void texts(ByteArrayOutputStream out, List<String> values) {
        if (values == null || values.size() > MAX_TEXT_ITEMS) {
            throw new IllegalArgumentException("Invalid text roster");
        }
        writeU16(out, values.size());
        byte[] previous = null;
        for (String value : values) {
            requireText(value, "tenant ACL name", MAX_NAME_BYTES);
            byte[] next = utf8(value);
            requireNameOrder(previous, next);
            frame(out, next);
            previous = next;
        }
    }

    private static void requireNameOrder(byte[] previous, byte[] next) {
        if (previous != null && Arrays.compareUnsigned(previous, next) >= 0) {
            throw new IllegalArgumentException("Tenant ACL names must be strictly ordered by UTF-8 bytes");
        }
    }

    private static void frame(ByteArrayOutputStream out, byte[] value) {
        if (value.length > MAX_FRAME_BYTES) {
            throw new IllegalArgumentException("Framed value too large");
        }
        writeU16(out, value.length);
        out.writeBytes(value);
    }

    private static void writeU16(ByteArrayOutputStream out, long value) {
        out.write((int) (value >>> U32_LOW_SHIFT) & BYTE_MASK);
        out.write((int) value & BYTE_MASK);
    }

    private static void writeU32(ByteArrayOutputStream out, long value) {
        out.write((int) (value >>> U32_TOP_SHIFT) & BYTE_MASK);
        out.write((int) (value >>> U32_MID_SHIFT) & BYTE_MASK);
        out.write((int) (value >>> U32_LOW_SHIFT) & BYTE_MASK);
        out.write((int) value & BYTE_MASK);
    }

    private static void writeU64(ByteArrayOutputStream out, long value) {
        for (int shift = U64_TOP_SHIFT; shift >= 0; shift -= 8) {
            out.write((int) (value >>> shift) & BYTE_MASK);
        }
    }

    private static byte[] u32(int value) {
        return new byte[] {(byte) (value >>> U32_TOP_SHIFT), (byte) (value >>> U32_MID_SHIFT),
                (byte) (value >>> U32_LOW_SHIFT), (byte) value};
    }

    private static byte[] u64(long value) {
        byte[] out = new byte[8];
        for (int i = 0; i < 8; i++) {
            out[i] = (byte) (value >>> (U64_TOP_SHIFT - 8 * i));
        }
        return out;
    }

    private static long readU32(byte[] value, int offset) {
        return ((long) (value[offset] & BYTE_MASK) << U32_TOP_SHIFT)
                | ((long) (value[offset + 1] & BYTE_MASK) << U32_MID_SHIFT)
                | ((long) (value[offset + 2] & BYTE_MASK) << U32_LOW_SHIFT)
                | (value[offset + 3] & BYTE_MASK);
    }

    private static long readU64(byte[] value, int offset) {
        long out = 0;
        for (int i = 0; i < 8; i++) {
            out = (out << 8) | (value[offset + i] & BYTE_MASK_LONG);
        }
        return out;
    }

    private static byte[] concat(byte[] a, byte[] b, int bLength) {
        byte[] out = new byte[a.length + bLength];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, bLength);
        return out;
    }

    private static byte[] sha256(byte[] value) {
        return sha256Digest().digest(value);
    }

    private static MessageDigest sha256Digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] fill(int value) {
        byte[] out = new byte[32];
        Arrays.fill(out, (byte) value);
        return out;
    }

    private static String hex(byte[] value) {
        return java.util.HexFormat.of().formatHex(value);
    }

    private static void requireProvider(int provider) {
        if (provider != PROVIDER_S3 && provider != PROVIDER_OSS) {
            throw new IllegalArgumentException("Unsupported object provider");
        }
    }

    private static void requireText(String value, String label, int maxBytes) {
        if (value == null || value.isBlank() || value.indexOf('\0') >= 0
                || value.getBytes(StandardCharsets.UTF_8).length > maxBytes) {
            throw new IllegalArgumentException("Invalid " + label);
        }
    }

    private static void requirePrefix(String value) {
        if (value == null || value.isEmpty() || value.length() > MAX_PREFIX_BYTES
                || !value.matches("[A-Za-z0-9/_.=-]+")
                || Arrays.stream(value.split("/", -1))
                        .anyMatch(part -> part.isEmpty() || part.equals(".") || part.equals(".."))) {
            throw new IllegalArgumentException("Invalid private object key prefix");
        }
    }
}
