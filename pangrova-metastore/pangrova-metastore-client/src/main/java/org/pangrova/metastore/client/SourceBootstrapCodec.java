package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RaftLogId;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.copyDigest;
import static org.pangrova.metastore.client.SourceBootstrapWire.MAX_BOOTSTRAP_ROWS;
import static org.pangrova.metastore.client.SourceBootstrapWire.MAX_NAME_BYTES;
import static org.pangrova.metastore.client.SourceBootstrapWire.MAX_TEXT_ITEMS;
import static org.pangrova.metastore.client.SourceBootstrapWire.ROW_ENVELOPE_BYTES;
import static org.pangrova.metastore.client.SourceBootstrapWire.U64_TOP_SHIFT;
import static org.pangrova.metastore.client.SourceBootstrapWire.ZERO_DIGEST;
import static org.pangrova.metastore.client.SourceBootstrapWire.ascii;
import static org.pangrova.metastore.client.SourceBootstrapWire.envelope;
import static org.pangrova.metastore.client.SourceBootstrapWire.frame;
import static org.pangrova.metastore.client.SourceBootstrapWire.requirePrefix;
import static org.pangrova.metastore.client.SourceBootstrapWire.requireProvider;
import static org.pangrova.metastore.client.SourceBootstrapWire.requireText;
import static org.pangrova.metastore.client.SourceBootstrapWire.sha256;
import static org.pangrova.metastore.client.SourceBootstrapWire.utf8;
import static org.pangrova.metastore.client.SourceBootstrapWire.writeU32;
import static org.pangrova.metastore.client.SourceBootstrapWire.writeU64;

/**
 * Canonical original source bootstrap and catalog-configuration qualification
 * encodings. These are the exact typed operator artifacts accepted by the
 * production Rust MetaServer; the signer keys and signatures are supplied by
 * the independent operator signer and are never generated here.
 */
@Internal
public final class SourceBootstrapCodec {
    public static final ByteString SOURCE_SCOPE = ByteString.copyFromUtf8("system/security-source-publication/v1");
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
    private static final long FEATURE_ROOT_DIRECTORY = 64L;
    private static final int KIND_SCOPE_RECOVERY_PENDING = 53;
    private static final int MAX_ID = 128;
    private static final int REQUIRED_FRAME_PURPOSES = 15;
    private static final int SEMANTIC_DEFINITIONS = 16;
    private static final int TASK_WINDOW_ORIGINALS = 32;
    private static final int GENERATED_PUBLICATIONS = 512;
    private static final int MATERIALIZATION_DEFINITIONS = 256;
    private static final int STREAM_DEFINITIONS = 128;
    private static final int QUALITY_RESULTS = 64;
    private static final int MAX_OBJECT_KEY_BYTES = 2048;
    private static final int MAX_VERSION_BYTES = 1024;
    private static final int MAX_PAGE_BYTES = 1280 * 1024;
    private static final int MAX_EVIDENCE_BYTES = 8192;
    private static final int MAX_ROLE_BODY = 4096;
    private static final byte[] ZERO_SIGNATURE = new byte[64];
    private static final int SIGNER_AND_SIGNATURE_BYTES = 32 + ZERO_SIGNATURE.length;
    private static final int MAX_OBJECT_HOST_BYTES = 253;
    private static final int ROW_FRAME_BYTES = Byte.BYTES + Integer.BYTES;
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
                    | STREAM_DEFINITIONS | MATERIALIZATION_DEFINITIONS | GENERATED_PUBLICATIONS;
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
            SourceBootstrapWire.requireInitialBounds(records, bytes, authorizationRevision, maxKeyBytes,
                    maxValueBytes, referenceRecords, referenceBytes);
            if (pages <= 0 || pages > records || pages < (records + MAX_BOOTSTRAP_ROWS - 1) / MAX_BOOTSTRAP_ROWS) {
                throw new IllegalArgumentException("Invalid initial source authority checkpoint");
            }
        }

        @Override public byte[] semanticRosterSha256() { return semanticRosterSha256.clone(); }
        @Override public byte[] originAuthoritySha256() { return originAuthoritySha256.clone(); }

        void requirePageSize(int count) {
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
            SourceBootstrapWire.requirePolicyBounds(maximumRecords, maximumBytes, watchEvents,
                    catalogBaselineMaxRecords, catalogBaselineMaxBytes);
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
            SourceBootstrapWire.appendRoute(payload, route);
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

        int compareKey(Row other) {
            return Arrays.compareUnsigned(relativeKey, other.relativeKey);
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

    /** A decision for one Iceberg field, including restricted fields in the signed roster. */
    public record ReadColumn(int fieldId, String name, boolean readable, Optional<String> mask) {
        public ReadColumn {
            if (fieldId <= 0) throw new IllegalArgumentException("Invalid Iceberg field ID");
            QualityRuleIntentCodec.identifier(name, MAX_NAME_BYTES);
            if (!readable && mask.isPresent()) throw new IllegalArgumentException("Mask on a denied Iceberg field");
            mask.ifPresent(SourceBootstrapCodec::policyText);
        }
    }

    /** One Paimon SDK schema column; field identifiers are zero-based in Paimon. */
    public record PaimonReadColumn(int fieldId, String name, boolean readable, Optional<String> mask) {
        public PaimonReadColumn {
            if (fieldId < 0) throw new IllegalArgumentException("Invalid Paimon field ID");
            QualityRuleIntentCodec.identifier(name, MAX_NAME_BYTES);
            if (!readable && mask.isPresent()) throw new IllegalArgumentException("Mask on a denied Paimon field");
            mask.ifPresent(SourceBootstrapCodec::policyText);
        }
    }

    /** Full set of directly assigned roles in the same authorization revision. */
    public record ReadSubject(String principal, long authorizationRevision, List<String> directRoles) {
        public ReadSubject {
            SourceBootstrapRoster.policyName(principal);
            directRoles = List.copyOf(directRoles);
            if (authorizationRevision <= 0 || directRoles.isEmpty() || directRoles.size() > MAX_TEXT_ITEMS) {
                throw new IllegalArgumentException("Invalid Iceberg read subject");
            }
            byte[] previous = null;
            for (String role : directRoles) {
                byte[] next = SourceBootstrapRoster.policyName(role);
                SourceBootstrapWire.requireNameOrder(previous, next);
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

        void append(ByteArrayOutputStream payload) {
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

    /** Build the canonical ACL authorization revision row for a source bootstrap page. */
    public static Row aclAuthorizationRevision(long revision) {
        return SourceBootstrapRoster.aclAuthorizationRevision(revision);
    }

    /** An active tenant member without implicit catalog privileges. */
    public static Row aclMember(String tenant, String principal) {
        return SourceBootstrapRoster.aclMember(tenant, principal);
    }

    /** The signed query limits bind the admission policy to the tenant roster. */
    public static Row aclTenant(String tenant, boolean active, List<String> allowedCatalogs,
            List<String> allowedSchemas, TenantQueryLimits limits) {
        return SourceBootstrapRoster.aclTenant(tenant, active, allowedCatalogs, allowedSchemas, limits);
    }

    /** Authorize unmasked rows for the first exact Paimon declaration and original subject only. */
    public static Row aclPaimonRead(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, String fingerprint, ReadSubject subject) {
        return SourceBootstrapRoster.aclPaimonRead(tenant, catalog, schema, table, catalogIncarnation,
                catalogRevision, fingerprint, subject);
    }

    /** A restricted Paimon read bound to one exact table, incarnation, principal, schema and first occupant. */
    public static Row aclPaimonRestrictedRead(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, String fingerprint, ReadSubject subject,
            Optional<String> rowFilter, List<PaimonReadColumn> columns) {
        return SourceBootstrapRoster.aclPaimonRestrictedRead(tenant, catalog, schema, table, catalogIncarnation,
                catalogRevision, fingerprint, subject, rowFilter, columns);
    }

    /** A single explicitly private operator descriptor before provider I/O. A signed roster does not create the descriptor. */
    public static Row aclPrivatePaimonCatalog(String tenant, SourceCatalogIntentCodec.CatalogDraft draft, ReadSubject operator) {
        var p = draft.projection();
        if (p.use() != CatalogCellVerifier.CatalogUse.PRIVATE_RETAINED_METADATA || !p.provider().equals("paimon")
                || p.revision() != 1 || !p.tenants().equals(List.of(tenant)) || p.nativeFormatOwner().isEmpty()
                || !p.nativeFormatOwner().orElseThrow().internalMetaManaged()) throw new IllegalArgumentException("Expected one private Paimon deployment");
        return SourceBootstrapRoster.aclPrivatePaimonCatalog(tenant, p.name(), p.incarnation(), operator,
                SourceCatalogIntentCodec.originalDraftDigest(draft));
    }

    /** Operator-sign one private Paimon first registration, not permission to read, append or publish. */
    public static Row aclPrivatePaimonCreate(String tenant, String catalog, String schema, String table,
            String incarnation, long catalogRevision, String rawRequest, String fingerprint, java.util.UUID writerId, String writeRequest, ReadSubject subject) {
        return aclPrivatePaimonCreate(tenant, catalog, schema, table, incarnation, catalogRevision,
                rawRequest, fingerprint, writerId, writeRequest, subject, List.of());
    }

    /** The only allowed successor writes against this grant's actual first publication, never arbitrary history. */
    public record PrivatePaimonSuccessor(java.util.UUID query, String rawRequest) {
        public PrivatePaimonSuccessor {
            if (query.version()!=4 || query.variant()!=2 || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(rawRequest)
                    || rawRequest.equals("0".repeat(64))) throw new IllegalArgumentException("Invalid original successor writer");
        }
    }

    public record PrivatePaimonDataset(TrainingDatasetClient.Key key,String owner,java.util.UUID query,
            String rawRequest,long snapshot) {
        public PrivatePaimonDataset {
            org.pangrova.common.connector.SnapshotPinTags.requireTrainingDatasetOwnerId(owner);
            if (query.version()!=4 || query.variant()!=2 || snapshot!=1 || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(rawRequest)) {
                throw new IllegalArgumentException("Expected the original Dataset CREATE bound to first publication");
            }
        }
    }
    public static Row aclPrivatePaimonCreate(String tenant,String catalog,String schema,String table,String incarnation,
            long catalogRevision,String rawRequest,String fingerprint,java.util.UUID writerId,String writeRequest,
            ReadSubject subject,List<PrivatePaimonDataset> datasets) {
        return aclPrivatePaimonCreate(tenant,catalog,schema,table,incarnation,catalogRevision,rawRequest,fingerprint,
                writerId,writeRequest,subject,datasets,Optional.empty());
    }
    public static Row aclPrivatePaimonCreate(String tenant,String catalog,String schema,String table,String incarnation,
            long catalogRevision,String rawRequest,String fingerprint,java.util.UUID writerId,String writeRequest,
            ReadSubject subject,List<PrivatePaimonDataset> datasets,Optional<PrivatePaimonSuccessor> successor) {
        return SourceBootstrapRoster.aclPrivatePaimonCreate(tenant,catalog,schema,table,incarnation,catalogRevision,
                rawRequest,fingerprint,writerId,writeRequest,subject,datasets,successor);
    }

    /** Signed permission for the first UUID occupying one future generated table name. */
    public static Row aclGeneratedWrite(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, String declarationSha256, ReadSubject subject,
            Optional<String> rowFilter, List<ReadColumn> columns) {
        return SourceBootstrapRoster.aclGeneratedWrite(tenant, catalog, schema, table, catalogIncarnation,
                catalogRevision, declarationSha256, subject, rowFilter, columns);
    }

    /** Operator-signed complete native schema for one future first ordinary append. No row reads. */
    public static Row aclOrdinaryFirstWrite(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, ReadSubject subject, List<ReadColumn> columns) {
        return SourceBootstrapRoster.aclOrdinaryFirstWrite(tenant, catalog, schema, table, catalogIncarnation,
                catalogRevision, subject, columns);
    }

    /**
     * Independent operator grant for positive snapshots of the first ordinary table UUID.
     * No snapshot or membership is asserted here. Meta must prove the native chain on every read.
     */
    public static Row aclOrdinaryRead(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, ReadSubject subject, List<ReadColumn> columns) {
        return SourceBootstrapRoster.aclOrdinaryRead(tenant, catalog, schema, table, catalogIncarnation,
                catalogRevision, subject, columns);
    }

    /** Additional restrictions on current role grants bound to the exact Iceberg metadata file. */
    public static Row aclIcebergRead(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, UUID tableUuid, ReadSubject subject, ReadSnapshot snapshot,
            Optional<String> rowFilter, List<ReadColumn> columns) {
        return SourceBootstrapRoster.aclIcebergRead(tenant, catalog, schema, table, catalogIncarnation,
                tableUuid, subject, snapshot, rowFilter, columns);
    }

    /** Build the canonical per-tenant SQL session roster row for a source bootstrap page. */
    public static Row sessionTenantRoster(String tenant) {
        return SourceBootstrapRoster.sessionTenantRoster(tenant);
    }

    static byte[] policyText(String value) {
        return SourceBootstrapRoster.policyText(value);
    }

    static byte[] tenantRosterCommitment(String tenant) {
        return SourceBootstrapRoster.tenantRosterCommitment(tenant);
    }

    static Row catalogRow(Row selected, SourceCatalogIntentCodec.CatalogProjection projection,
            TransferObject config, byte[] fingerprint, byte[] verifiedReceipt) {
        return SourceBootstrapRoster.catalogRow(selected, projection, config, fingerprint, verifiedReceipt);
    }

    /** Validate and hash the complete canonical initial source roster. */
    public static RosterSummary rosterSummary(List<Row> input) {
        return SourceBootstrapRoster.rosterSummary(input, null);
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
        RosterSummary summary = SourceBootstrapRoster.rosterSummary(rows, policy);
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
        SourceBootstrapWire.writeU16(out, rows.size());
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
        SourceBootstrapWire.appendInstant(out, deadline);
        SourceBootstrapWire.appendRoute(out, targetRoute);
        writeU32(out, 1 + Integer.BYTES + signedArtifact.size());
        out.write(importPage ? 1 : 2);
        writeU32(out, signedArtifact.size());
        var digest = SourceBootstrapWire.sha256Digest();
        digest.update(out.toByteArray());
        digest.update(signedArtifact.asReadOnlyByteBuffer());
        return digest.digest();
    }

    /** Exact canonical body of the independently signed catalog-config release role. */
    public static byte[] catalogConfigAcceptanceBody(SourcePolicy policy) {
        Objects.requireNonNull(policy);
        String cohort = "META_CATALOG_CONFIG_V17:" + SourceBootstrapWire.hex(policy.catalogConfig.commitment());
        var out = new ByteArrayOutputStream();
        for (String value : new String[]{"pangrova-independent-role-acceptance-v1",
                "META_CATALOG_CONFIG_PROVIDER", "e".repeat(FIXTURE_SIGNER_BYTES), "fixture", "osx-aarch_64",
                "49", "1"}) {
            frame(out, ascii(value));
        }
        for (byte[] hash : new byte[][]{SourceBootstrapWire.fill(1), SourceBootstrapWire.fill(2),
                SourceBootstrapWire.fill(3), SourceBootstrapWire.fill(4)}) {
            frame(out, ascii(SourceBootstrapWire.hex(hash)));
        }
        frame(out, ascii("fixture-role"));
        frame(out, ascii(SourceBootstrapWire.hex(SourceBootstrapWire.fill(9))));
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
        SourceBootstrapWire.appendInstant(out, deadline);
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
}
