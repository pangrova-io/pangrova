package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.SourceBootstrapCodec.CatalogConfigPolicy;
import org.pangrova.metastore.client.SourceBootstrapCodec.PaimonReadColumn;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadColumn;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadSnapshot;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadSubject;
import org.pangrova.metastore.client.SourceBootstrapCodec.RosterSummary;
import org.pangrova.metastore.client.SourceBootstrapCodec.Row;
import org.pangrova.metastore.client.SourceBootstrapCodec.SourcePolicy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.copyDigest;
import static org.pangrova.metastore.client.SourceBootstrapCodec.SOURCE_SCOPE;
import static org.pangrova.metastore.client.SourceBootstrapWire.BYTE_MASK;
import static org.pangrova.metastore.client.SourceBootstrapWire.MAX_BOOTSTRAP_ROWS;
import static org.pangrova.metastore.client.SourceBootstrapWire.MAX_NAME_BYTES;
import static org.pangrova.metastore.client.SourceBootstrapWire.MAX_TEXT_ITEMS;
import static org.pangrova.metastore.client.SourceBootstrapWire.ROW_ENVELOPE_BYTES;
import static org.pangrova.metastore.client.SourceBootstrapWire.ZERO_DIGEST;
import static org.pangrova.metastore.client.SourceBootstrapWire.ascii;
import static org.pangrova.metastore.client.SourceBootstrapWire.envelope;
import static org.pangrova.metastore.client.SourceBootstrapWire.frame;
import static org.pangrova.metastore.client.SourceBootstrapWire.hex;
import static org.pangrova.metastore.client.SourceBootstrapWire.readU32;
import static org.pangrova.metastore.client.SourceBootstrapWire.readU64;
import static org.pangrova.metastore.client.SourceBootstrapWire.requireNameOrder;
import static org.pangrova.metastore.client.SourceBootstrapWire.requireText;
import static org.pangrova.metastore.client.SourceBootstrapWire.sha256;
import static org.pangrova.metastore.client.SourceBootstrapWire.sha256Digest;
import static org.pangrova.metastore.client.SourceBootstrapWire.texts;
import static org.pangrova.metastore.client.SourceBootstrapWire.u32;
import static org.pangrova.metastore.client.SourceBootstrapWire.u64;
import static org.pangrova.metastore.client.SourceBootstrapWire.utf8;
import static org.pangrova.metastore.client.SourceBootstrapWire.writeU16;
import static org.pangrova.metastore.client.SourceBootstrapWire.writeU32;
import static org.pangrova.metastore.client.SourceBootstrapWire.writeU64;

/** Canonical source row encoding, identity checks and ordered roster commitments. */
final class SourceBootstrapRoster {
    private static final byte[] ROSTER_DOMAIN = ascii("PANGROVA-META-INITIAL-SOURCE-AUTHORITY-ROSTER-V17\0");
    private static final byte[] IMMUTABLE_TENANTS_DOMAIN = ascii("PANGROVA-META-IMMUTABLE-TENANTS-V17\0");
    private static final byte[] ROSTER_ROOT_DOMAIN = ascii("PANGROVA-META-SOURCE-ROSTER-ROOT-V17\0");
    private static final byte[] TENANT_ROSTER_DOMAIN = ascii("PANGROVA-META-SQL-ROSTER-TENANT-V17\0");
    private static final long FEATURE_SOURCE_PUBLICATION = 256L;
    private static final int KIND_SOURCE_ACL = 39;
    private static final int KIND_SOURCE_SQL_SESSION = 46;
    private static final int MAX_ACL_PAYLOAD_BYTES = 1024 * 1024;
    private static final int CATALOG_CELL_TAG = 6;
    private static final int ACL_TAG = 30;
    private static final int SESSION_ROSTER_TAG = 36;
    private static final int ACL_MEMBERSHIP_TAG = 2;
    private static final int ACL_REVISION_TAG = 6;
    private static final int ACL_PAIMON_READ_TAG = 12;
    private static final int ACL_PAIMON_RESTRICTED_READ_TAG = 17;
    private static final int ACL_ICEBERG_READ_TAG = 7;
    private static final int ACL_GENERATED_WRITE_TAG = 11;
    private static final int ACL_ORDINARY_FIRST_WRITE_TAG = 13;
    private static final int ACL_ORDINARY_READ_TAG = 18;
    private static final int ACL_PAIMON_PRIVATE_CREATE_TAG = 14;
    private static final int ACL_PAIMON_PRIVATE_CATALOG_TAG = 15;
    private static final int MAX_READ_COLUMNS = 1024;
    private static final int SESSION_ROSTER_FIELD_TAG = 4;
    private static final int ACL_TENANT_FIELD_TAG = 1;
    private static final int ROW_TRAILING_RECORD_BYTES = 8;
    private static final int FEATURE_OFFSET = 4;
    private static final int REVISION_OFFSET = 12;
    private static final int PAYLOAD_LENGTH_OFFSET = 20;
    private static final int HEADER_FEATURES_END = 12;

    private SourceBootstrapRoster() {}

    /** Build the canonical ACL authorization revision row for a source bootstrap page. */
    static Row aclAuthorizationRevision(long revision) {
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
    static Row aclMember(String tenant, String principal) {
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
    static Row aclTenant(String tenant, boolean active, List<String> allowedCatalogs,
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

    /** Only CREATE may claim this exact declaration. A later table cannot inherit the raw-read policy. */
    static Row aclPaimonRead(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, String fingerprint, ReadSubject subject) {
        if (catalogRevision <= 0 || ZERO_DIGEST.equals(fingerprint)) {
            throw new IllegalArgumentException("Invalid Paimon catalog revision or schema fingerprint");
        }
        var payload = new ByteArrayOutputStream();
        payload.write(ACL_PAIMON_READ_TAG);
        for (String value : List.of(tenant, catalog, schema, table, catalogIncarnation)) {
            frame(payload, policyName(value));
        }
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        frame(key, payload.toByteArray());
        writeU64(payload, catalogRevision);
        frame(payload, utf8(subject.principal()));
        writeU64(payload, subject.authorizationRevision());
        texts(payload, subject.directRoles());
        payload.writeBytes(SourceCatalogIntentCodec.digestBytes(fingerprint));
        payload.write(0);
        byte[] value = envelope(KIND_SOURCE_ACL, 1, FEATURE_SOURCE_PUBLICATION, payload.toByteArray());
        return new Row(key.toByteArray(), value, 1, false);
    }

    /** Restricted rows bound to one exact principal and first occupant; old whole-table cells stay unchanged. */
    static Row aclPaimonRestrictedRead(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, String fingerprint, ReadSubject subject,
            Optional<String> rowFilter, List<PaimonReadColumn> columns) {
        columns = List.copyOf(columns);
        if (catalogRevision <= 0 || ZERO_DIGEST.equals(fingerprint) || columns.isEmpty()
                || columns.size() > MAX_READ_COLUMNS) {
            throw new IllegalArgumentException("Invalid Paimon restricted read policy");
        }
        int previous = -1;
        var names = new HashSet<String>();
        for (var column : columns) {
            if (column.fieldId() <= previous || !names.add(column.name().toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException("Duplicate or unordered Paimon read fields");
            }
            previous = column.fieldId();
        }
        rowFilter.ifPresent(SourceBootstrapRoster::policyText);
        var payload = new ByteArrayOutputStream();
        payload.write(ACL_PAIMON_RESTRICTED_READ_TAG);
        for (String value : List.of(tenant, catalog, schema, table, catalogIncarnation)) {
            frame(payload, policyName(value));
        }
        writeU64(payload, catalogRevision);
        frame(payload, policyName(subject.principal()));
        writeU64(payload, subject.authorizationRevision());
        texts(payload, subject.directRoles());
        payload.writeBytes(SourceCatalogIntentCodec.digestBytes(fingerprint));
        payload.write(0); // Only the original CREATE may bind the first UUID and schema.
        writeExpression(payload, rowFilter);
        writePaimonReadColumns(payload, columns);
        requireAclSize(payload.size());
        byte[] value = envelope(KIND_SOURCE_ACL, 1, FEATURE_SOURCE_PUBLICATION, payload.toByteArray());
        var identity = new ByteArrayOutputStream();
        identity.write(ACL_PAIMON_RESTRICTED_READ_TAG);
        for (String name : List.of(tenant, catalog, schema, table, catalogIncarnation)) {
            frame(identity, policyName(name));
        }
        frame(identity, policyName(subject.principal()));
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        frame(key, identity.toByteArray());
        return new Row(key.toByteArray(), value, 1, false);
    }

    private static void writePaimonReadColumns(ByteArrayOutputStream payload, List<PaimonReadColumn> columns) {
        writeU16(payload, columns.size());
        for (PaimonReadColumn column : columns) {
            writeU32(payload, column.fieldId());
            frame(payload, policyText(column.name()));
            payload.write(column.readable() ? 1 : 0);
            writeExpression(payload, column.mask());
        }
    }

    static Row aclPrivatePaimonCatalog(String tenant, String catalog, String incarnation, ReadSubject actor, String draft) {
        if (ZERO_DIGEST.equals(draft)) throw new IllegalArgumentException("Missing original private catalog draft");
        var body = new ByteArrayOutputStream();
        body.write(ACL_PAIMON_PRIVATE_CATALOG_TAG);
        for (var name : List.of(tenant, catalog, incarnation)) frame(body, policyName(name));
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        frame(key, body.toByteArray());
        frame(body, policyName(actor.principal()));
        writeU64(body, actor.authorizationRevision());
        texts(body, actor.directRoles());
        body.writeBytes(SourceCatalogIntentCodec.digestBytes(draft));
        return new Row(key.toByteArray(), envelope(KIND_SOURCE_ACL, 1, FEATURE_SOURCE_PUBLICATION, body.toByteArray()), 1, false);
    }

    static Row aclPrivatePaimonCreate(String tenant, String catalog, String schema, String table,
            String incarnation, long catalogRevision, String rawRequest, String fingerprint, java.util.UUID writerId, String writeRequest, ReadSubject subject,
            List<SourceBootstrapCodec.PrivatePaimonDataset> datasets, Optional<SourceBootstrapCodec.PrivatePaimonSuccessor> successor) {
        if (catalogRevision < 1 || ZERO_DIGEST.equals(rawRequest) || ZERO_DIGEST.equals(fingerprint)
                || writerId == null || writerId.version() != 4 || writerId.variant() != 2
                || ZERO_DIGEST.equals(writeRequest) || rawRequest.equals(writeRequest)) {
            throw new IllegalArgumentException("Invalid private Paimon registration");
        }
        var body = new ByteArrayOutputStream();
        body.write(ACL_PAIMON_PRIVATE_CREATE_TAG);
        for (var name : List.of(tenant, catalog, schema, table, incarnation)) frame(body, policyName(name));
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        frame(key, body.toByteArray());
        writeU64(body, catalogRevision);
        frame(body, utf8(subject.principal()));
        writeU64(body, subject.authorizationRevision());
        texts(body, subject.directRoles());
        body.writeBytes(SourceCatalogIntentCodec.digestBytes(rawRequest));
        body.writeBytes(SourceCatalogIntentCodec.digestBytes(fingerprint));
        frame(body, utf8(writerId.toString()));
        body.writeBytes(SourceCatalogIntentCodec.digestBytes(writeRequest));
        datasets=List.copyOf(datasets);
        if(datasets.size()>2 || datasets.stream().map(SourceBootstrapCodec.PrivatePaimonDataset::key).distinct().count()!=datasets.size()
                || datasets.stream().map(SourceBootstrapCodec.PrivatePaimonDataset::owner).distinct().count()!=datasets.size()
                || datasets.stream().map(SourceBootstrapCodec.PrivatePaimonDataset::query).distinct().count()!=datasets.size()
                || datasets.stream().map(SourceBootstrapCodec.PrivatePaimonDataset::rawRequest).distinct().count()!=datasets.size()) {
            throw new IllegalArgumentException("Distinct signed Dataset originals required");
        }
        body.write(datasets.size() | (successor.isPresent() ? 0x80 : 0));
        if (successor.isPresent()) {
            var next=successor.orElseThrow();
            if (next.query().equals(writerId) || next.rawRequest().equals(writeRequest) || next.rawRequest().equals(rawRequest)
                    || datasets.stream().anyMatch(d -> d.query().equals(next.query()) || d.rawRequest().equals(next.rawRequest()))) {
                throw new IllegalArgumentException("Successor must be a different exact original");
            }
            frame(body,utf8(next.query().toString()));body.writeBytes(SourceCatalogIntentCodec.digestBytes(next.rawRequest()));
        }
        for (var dataset:datasets) {
            if (!tenant.equals(dataset.key().tenant()) || dataset.query().equals(writerId)
                    || List.of(ZERO_DIGEST,rawRequest,writeRequest).contains(dataset.rawRequest())) {
                throw new IllegalArgumentException("Private Dataset scope differs from the enrolled source");
            }
            var k=dataset.key();
            for(var name:List.of(k.tenant(),k.catalog(),k.schema(),k.dataset())) frame(body,policyName(name));
            writeU64(body,k.version());frame(body,utf8(dataset.owner()));frame(body,utf8(dataset.query().toString()));
            body.writeBytes(SourceCatalogIntentCodec.digestBytes(dataset.rawRequest()));writeU64(body,dataset.snapshot());
        }
        body.write(0); // Only the real CREATE apply may claim it.
        return new Row(key.toByteArray(), envelope(KIND_SOURCE_ACL, 1, FEATURE_SOURCE_PUBLICATION, body.toByteArray()), 1, false);
    }

    static Row aclOrdinaryFirstWrite(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, ReadSubject subject, List<ReadColumn> columns) {
        return ordinaryPolicy(ACL_ORDINARY_FIRST_WRITE_TAG, tenant, catalog, schema, table,
                catalogIncarnation, catalogRevision, subject, columns);
    }

    static Row aclOrdinaryRead(String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, ReadSubject subject, List<ReadColumn> columns) {
        return ordinaryPolicy(ACL_ORDINARY_READ_TAG, tenant, catalog, schema, table,
                catalogIncarnation, catalogRevision, subject, columns);
    }

    private static Row ordinaryPolicy(int tag, String tenant, String catalog, String schema, String table,
            String catalogIncarnation, long catalogRevision, ReadSubject subject, List<ReadColumn> columns) {
        columns = List.copyOf(columns);
        if (catalogRevision <= 0 || columns.isEmpty() || columns.size() > MAX_READ_COLUMNS
                || columns.stream().anyMatch(c -> !c.readable() || c.mask().isPresent())) {
            throw new IllegalArgumentException("Incomplete unfiltered ordinary Iceberg schema");
        }
        var payload = new ByteArrayOutputStream();
        payload.write(tag);
        for (String value : List.of(tenant, catalog, schema, table, catalogIncarnation)) {
            frame(payload, policyName(value));
        }
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        frame(key, payload.toByteArray());
        writeU64(payload, catalogRevision);
        frame(payload, utf8(subject.principal()));
        writeU64(payload, subject.authorizationRevision());
        texts(payload, subject.directRoles());
        writeReadColumns(payload, columns);
        payload.write(0); // Unclaimed: only the first CREATE can consume the actual UUID.
        return new Row(key.toByteArray(), envelope(KIND_SOURCE_ACL, 1, FEATURE_SOURCE_PUBLICATION,
                payload.toByteArray()), 1, false);
    }

    /** Signed permission for the first UUID occupying one future generated table name. */
    static Row aclGeneratedWrite(String tenant, String catalog, String schema, String table,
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
    static Row aclIcebergRead(String tenant, String catalog, String schema, String table,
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

    static byte[] policyName(String value) {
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
    static Row sessionTenantRoster(String tenant) {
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

    static RosterSummary rosterSummary(List<Row> input, SourcePolicy policy) {
        List<Row> rows = orderedRows(input, policy);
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
            byte[] relative = row.relativeKey();
            byte[] raw = row.value();
            if (row.cellTag() == CATALOG_CELL_TAG) {
                var descriptor = CatalogCellVerifier.bootstrap(ByteString.copyFrom(relative), ByteString.copyFrom(raw));
                if (descriptor.current() != row.currentCatalog()) {
                    throw new IllegalArgumentException("Bootstrap catalog row kind mismatch");
                }
                if (policy != null) requireCatalogProvider(descriptor, policy.catalogConfig());
                if (descriptor.current()) current.add(descriptor);
                else revisions.put(descriptor.revisionKey(), descriptor.commitment());
            } else {
                if (row.cellTag() == 2 || row.cellTag() == 5) {
                    history.add(relative, raw, row.cellTag(), row.currentCatalog());
                } else {
                    checkReadableRow(row, raw, relative);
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
        requireComplete(policy, rows, current, revisions, history);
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

    private static List<Row> orderedRows(List<Row> input, SourcePolicy policy) {
        Objects.requireNonNull(input);
        if (input.isEmpty() || input.size() > MAX_BOOTSTRAP_ROWS) {
            throw new IllegalArgumentException("Invalid bootstrap page row count");
        }
        List<Row> rows = new ArrayList<>(input);
        if (rows.isEmpty() || rows.size() > MAX_BOOTSTRAP_ROWS) {
            throw new IllegalArgumentException("Invalid bootstrap page row count");
        }
        if (policy != null) policy.initialAuthority().requirePageSize(rows.size());
        rows.sort(Row::compareKey);
        for (int i = 1; i < rows.size(); i++) {
            if (rows.get(i - 1).compareKey(rows.get(i)) == 0) {
                throw new IllegalArgumentException("Duplicate source bootstrap relative key");
            }
        }
        return rows;
    }

    private static void requireComplete(SourcePolicy policy, List<Row> rows,
            List<CatalogCellVerifier.BootstrapCatalog> current, java.util.Map<ByteString, ByteString> revisions,
            SourceBootstrapHistory history) {
        // Partial pages may have a matching immutable revision on a later page.
        boolean complete = policy == null || policy.initialAuthority().pages() == 1;
        for (var descriptor : current) {
            ByteString revision = revisions.get(descriptor.revisionKey());
            if ((complete || revision != null) && !descriptor.commitment().equals(revision)) {
                throw new IllegalArgumentException("Missing or inconsistent immutable catalog revision");
            }
        }
        history.requireComplete(rows, current, complete);
    }

    private static void appendRosterRow(MessageDigest digest, byte[] relative, byte[] raw) {
        digest.update(u32(relative.length));
        digest.update(relative);
        int end = raw.length - SourceBootstrapWire.ROW_CHECKSUM_BYTES;
        digest.update(u32(end - ROW_TRAILING_RECORD_BYTES));
        digest.update(raw, 0, HEADER_FEATURES_END);
        digest.update(raw, PAYLOAD_LENGTH_OFFSET, end - PAYLOAD_LENGTH_OFFSET);
    }

    private static void requireCatalogProvider(CatalogCellVerifier.BootstrapCatalog descriptor,
            CatalogConfigPolicy policy) {
        var config = descriptor.config().revision();
        String key = policy.keyPrefix() + "/" + hex(sha256(utf8(descriptor.name()))) + "/"
                + hex(sha256(utf8(descriptor.incarnation()))) + "/" + descriptor.revision() + "/"
                + descriptor.config().contentSha256() + ".json";
        if (ImmutableRootRefCodec.provider(config.provider()) != policy.provider()
                || !hex(policy.scopeSha256()).equals(config.scopeSha256()) || !key.equals(config.objectKey())) {
            throw new IllegalArgumentException("Bootstrap catalog configuration differs from provider policy");
        }
    }

    private static void checkReadableRow(Row row, byte[] raw, byte[] relative) {
        if (relative.length < 3 || raw.length < ROW_ENVELOPE_BYTES) {
            throw new IllegalArgumentException("Malformed source row");
        }
        int len = requireEnvelope(row, raw, relative);
        SourceBootstrapWire.requireChecksum(raw);
        if (relative[1] != 1 || len <= 0) {
            throw new IllegalArgumentException("Malformed source row relative key");
        }
        if (relative[0] == ACL_TAG) {
            requireAclSize(len);
            requireAclIdentity(relative, raw, len);
        }
    }

    private static int requireEnvelope(Row row, byte[] raw, byte[] relative) {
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
        if (row.currentCatalog() || row.cellTag() != expectedTag || raw[2] != 0 || raw[3] != 0
                || kind != expectedKind || features != FEATURE_SOURCE_PUBLICATION || revision != 1
                || len != raw.length - ROW_ENVELOPE_BYTES) {
            throw new IllegalArgumentException("Malformed source bootstrap row envelope");
        }
        return len;
    }

    /** Match the physical key to the logical ACL identity encoded by the original cell. */
    private static void requireAclIdentity(byte[] relative, byte[] raw, int length) {
        int start = PAYLOAD_LENGTH_OFFSET + Integer.BYTES;
        var key = new ByteArrayOutputStream();
        key.writeBytes(new byte[] {ACL_TAG, 1});
        frame(key, SOURCE_SCOPE.toByteArray());
        try (var in = new DataInputStream(new ByteArrayInputStream(raw, start, length))) {
            int tag = in.readUnsignedByte();
            if (tag == ACL_ICEBERG_READ_TAG || tag == ACL_GENERATED_WRITE_TAG || tag == ACL_PAIMON_READ_TAG
                    || tag == ACL_PAIMON_RESTRICTED_READ_TAG
                    || tag == ACL_ORDINARY_FIRST_WRITE_TAG || tag == ACL_ORDINARY_READ_TAG
                    || tag == ACL_PAIMON_PRIVATE_CREATE_TAG) {
                Row original = readTablePolicy(in, tag);
                if (in.read() != -1 || !Arrays.equals(relative, original.relativeKey())
                        || !Arrays.equals(raw, original.value())) {
                    throw new IllegalArgumentException("Table read policy differs from original");
                }
                return;
            }
            if (tag == ACL_PAIMON_PRIVATE_CATALOG_TAG) {
                String tenant = CatalogCellVerifier.text(in), name = CatalogCellVerifier.text(in), inc = CatalogCellVerifier.text(in);
                String actor = CatalogCellVerifier.text(in); long revision = in.readLong();
                int count = in.readUnsignedShort();
                if (count == 0 || count > MAX_TEXT_ITEMS) throw new IllegalArgumentException("Invalid private catalog actor");
                var roles = new ArrayList<String>(count);
                for (int i = 0; i < count; i++) roles.add(CatalogCellVerifier.text(in));
                String draft = java.util.HexFormat.of().formatHex(in.readNBytes(32));
                var original = aclPrivatePaimonCatalog(tenant,name,inc,new ReadSubject(actor,revision,roles),draft);
                if (in.read() != -1 || !Arrays.equals(relative,original.relativeKey()) || !Arrays.equals(raw,original.value())) {
                    throw new IllegalArgumentException("Private catalog operator selection changed");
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

    private static Row readTablePolicy(DataInputStream in, int tag) throws IOException {
        boolean write = tag == ACL_GENERATED_WRITE_TAG;
        boolean ordinary = tag == ACL_ORDINARY_FIRST_WRITE_TAG || tag == ACL_ORDINARY_READ_TAG;
        boolean privatePaimon = tag == ACL_PAIMON_PRIVATE_CREATE_TAG;
        boolean restrictedPaimon = tag == ACL_PAIMON_RESTRICTED_READ_TAG;
        boolean paimon = tag == ACL_PAIMON_READ_TAG || privatePaimon || restrictedPaimon;
        String tenant = CatalogCellVerifier.text(in);
        String catalog = CatalogCellVerifier.text(in);
        String schema = CatalogCellVerifier.text(in);
        String table = CatalogCellVerifier.text(in);
        String incarnation = CatalogCellVerifier.text(in);
        UUID tableUuid = ordinary || write || paimon ? null : new UUID(in.readLong(), in.readLong());
        long catalogRevision = ordinary || write || paimon ? in.readLong() : 0;
        String declaration = write ? java.util.HexFormat.of().formatHex(in.readNBytes(32)) : null;
        String principal = CatalogCellVerifier.text(in);
        long revision = in.readLong();
        int roleCount = in.readUnsignedShort();
        if (roleCount > MAX_TEXT_ITEMS) throw new IllegalArgumentException("Oversized Iceberg role roster");
        var roles = new ArrayList<String>(roleCount);
        for (int i = 0; i < roleCount; i++) roles.add(CatalogCellVerifier.text(in));
        var subject = new ReadSubject(principal, revision, roles);
        if (privatePaimon) {
            var hash = java.util.HexFormat.of();
            String request = hash.formatHex(in.readNBytes(32)), fingerprint = hash.formatHex(in.readNBytes(32));
            String id = CatalogCellVerifier.text(in), writeRequest = hash.formatHex(in.readNBytes(32));
            var writerId = UUID.fromString(id);
            int header=in.readUnsignedByte(),attached=header & 0x7f;
            Optional<SourceBootstrapCodec.PrivatePaimonSuccessor> successor=Optional.empty();
            if ((header & 0x80)!=0) {
                String original=CatalogCellVerifier.text(in);var next=UUID.fromString(original);
                if (!next.toString().equals(original)) throw new IllegalArgumentException("Noncanonical successor query");
                successor=Optional.of(new SourceBootstrapCodec.PrivatePaimonSuccessor(next,hash.formatHex(in.readNBytes(32))));
            }
            var datasets=new java.util.ArrayList<SourceBootstrapCodec.PrivatePaimonDataset>();
            if (attached>2) throw new IllegalArgumentException("Too many private Dataset originals");
            for(int i=0;i<attached;i++){
                var k = new TrainingDatasetClient.Key(CatalogCellVerifier.text(in),CatalogCellVerifier.text(in),
                        CatalogCellVerifier.text(in),CatalogCellVerifier.text(in),in.readLong());
                var owner=CatalogCellVerifier.text(in);var original=CatalogCellVerifier.text(in);
                var query=UUID.fromString(original);
                if (!query.toString().equals(original)) throw new IllegalArgumentException("Noncanonical private Dataset query");
                datasets.add(new SourceBootstrapCodec.PrivatePaimonDataset(k,owner,query,hash.formatHex(in.readNBytes(32)),in.readLong()));
            }
            if (!writerId.toString().equals(id) || in.readUnsignedByte() != 0) throw new IllegalArgumentException("Preclaimed private Paimon CREATE");
            return aclPrivatePaimonCreate(tenant, catalog, schema, table, incarnation, catalogRevision, request, fingerprint, writerId, writeRequest, subject, datasets, successor);
        }
        if (restrictedPaimon) {
            String fingerprint = java.util.HexFormat.of().formatHex(in.readNBytes(32));
            if (in.readUnsignedByte() != 0) throw new IllegalArgumentException("Preclaimed Paimon restricted read policy");
            Optional<String> filter = readExpression(in);
            int count = in.readUnsignedShort();
            if (count == 0 || count > MAX_READ_COLUMNS) throw new IllegalArgumentException("Empty Paimon read roster");
            var fields = new ArrayList<PaimonReadColumn>(count);
            for (int i = 0; i < count; i++) {
                fields.add(new PaimonReadColumn(in.readInt(), CatalogCellVerifier.text(in), in.readBoolean(),
                        readExpression(in)));
            }
            if (in.read() != -1) throw new IllegalArgumentException("Trailing Paimon restricted read bytes");
            return aclPaimonRestrictedRead(tenant, catalog, schema, table, incarnation, catalogRevision,
                    fingerprint, subject, filter, fields);
        }
        if (tag == ACL_PAIMON_READ_TAG) {
            String fingerprint = java.util.HexFormat.of().formatHex(in.readNBytes(32));
            if (in.readUnsignedByte() != 0) throw new IllegalArgumentException("Preclaimed Paimon read policy");
            return aclPaimonRead(tenant, catalog, schema, table, incarnation, catalogRevision, fingerprint, subject);
        }
        var snapshot = ordinary || write ? null : new ReadSnapshot(in.readLong(), CatalogCellVerifier.text(in), in.readLong(),
                TransferObject.read(in), IcebergReadRoster.read(in));
        Optional<String> filter = ordinary ? Optional.empty() : readExpression(in);
        int count = in.readUnsignedShort();
        if (count > MAX_READ_COLUMNS) throw new IllegalArgumentException("Oversized Iceberg column roster");
        var columns = new ArrayList<ReadColumn>(count);
        for (int i = 0; i < count; i++) {
            columns.add(new ReadColumn(in.readInt(), CatalogCellVerifier.text(in), in.readBoolean(),
                    readExpression(in)));
        }
        if (ordinary) {
            if (in.readUnsignedByte() != 0) throw new IllegalArgumentException("Preclaimed ordinary Iceberg policy");
            return ordinaryPolicy(tag, tenant, catalog, schema, table, incarnation, catalogRevision, subject, columns);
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
}
