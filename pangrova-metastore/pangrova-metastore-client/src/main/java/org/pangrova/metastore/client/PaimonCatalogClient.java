package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ManagedPaimonDropQuery;
import org.pangrova.protocol.meta.v1.ManagedPaimonSchemaObservation;
import org.pangrova.protocol.meta.v1.ManagedPaimonSchemaQuery;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogRequest;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Meta Paimon schema and publication entry points for one authenticated Coordinator. */
@Internal
public final class PaimonCatalogClient {
    public static final int MAX_SCHEMA_BYTES = 48 * 1024;
    private static final byte[] DECLARATION = ascii("PANGROVA-META-PAIMON-DECLARATION-V17\0");
    private static final int MAX_FRAME = 128 * 1024;
    private static final int MAX_TEXT_BYTES = 4096;
    private static final int MAX_NAME_UNITS = 255;
    private static final int MAX_ACTOR_UNITS = 512;
    private static final int MAX_NAME_BYTES = 3 * MAX_NAME_UNITS;
    private static final int MAX_ACTOR_BYTES = 3 * MAX_ACTOR_UNITS;
    private static final byte[] STATEMENT = ascii("PANGROVA-META-ORIGINAL-PAIMON-CREATE-DDL-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-ORIGINAL-PAIMON-CREATE-OP-V17\0");
    private final Channel channel;
    private final ReadRoute route;
    private final String certificate;

    PaimonCatalogClient(Channel channel, MetaRoute route, String certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = certificate;
        digestBytes(certificate);
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Expected the security source route");
        }
    }

    /** An authorized first append carries its original execution and one workflow deadline. */
    public PaimonPublicationClient publication(Schema parent, WriteQualityRules.Permit permit, Instant deadline,
            MetaCallDeadline workflow) {
        if (!certificate.equals(permit.original().owner().coordinatorCertificate()) || permit.proof().isPresent() && parent.parentSnapshot() <= 0
                || parent.headRevision()!=permit.original().expectedHeadRevision()
                || !parent.uuid().equals(permit.original().scope().tableUuid())) {
            throw new SecurityException("Paimon publication does not match the admitted writer and original quality scope");
        }
        return new PaimonPublicationClient(channel, route, parent, permit, deadline, workflow);
    }

    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, String tenant,
            String actor, long authorizationRevision, String catalog, String incarnation, long catalogRevision,
            String schema, String table, java.util.UUID uuid, String root, String storageNamespace,
            ByteString nativeNamespace, String fingerprint, byte[] schemaJson) {
        public Intent {
            Objects.requireNonNull(owner);
            digestBytes(acceptanceSha256);
            digestBytes(fingerprint);
            if (authorizationRevision <= 0 || catalogRevision <= 0 || tenant.length() > MAX_NAME_UNITS
                    || actor.length() > MAX_ACTOR_UNITS || nativeNamespace.isEmpty() || nativeNamespace.size() > 128
                    || !root.endsWith("/pg-" + Objects.requireNonNull(uuid))
                    || schemaJson.length == 0 || schemaJson.length > MAX_SCHEMA_BYTES) {
                throw new IllegalArgumentException("Invalid Paimon declaration");
            }
            schemaJson = schemaJson.clone();
        }

        @Override
        public byte[] schemaJson() { return schemaJson.clone(); }

        private byte[] declaration() {
            return encode(out -> {
                text(out, tenant, MAX_NAME_BYTES);
                text(out, catalog, 1024);
                text(out, schema, 1024);
                text(out, table, 1024);
                text(out, incarnation, MAX_TEXT_BYTES);
                out.writeLong(catalogRevision);
                out.writeLong(uuid.getMostSignificantBits());
                out.writeLong(uuid.getLeastSignificantBits());
                text(out, root, MAX_TEXT_BYTES);
                out.write(hash(new byte[0], SourceCatalogIntentCodec.utf8(storageNamespace, MAX_TEXT_BYTES)));
                SourceCatalogIntentCodec.frame(out, nativeNamespace.toByteArray());
                out.write(digestBytes(fingerprint));
                out.write(hash(new byte[0], schemaJson));
                text(out, actor, MAX_ACTOR_BYTES);
                text(out, owner.anchor().executionId(), 128);
            });
        }

        private byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptanceSha256));
                text(out, tenant, MAX_NAME_BYTES);
                text(out, actor, MAX_ACTOR_BYTES);
                out.writeLong(authorizationRevision);
                out.write(declaration());
                SourceCatalogIntentCodec.frame(out, schemaJson);
            });
        }
        public String statementSha256() {
            return HexFormat.of().formatHex(hash(STATEMENT, body()));
        }

        SourceAuthorityMutationRequest request(ReadRoute route, Instant deadline) {
            var operation = ByteString.copyFrom(hash(OPERATION,
                    encode(out -> text(out, owner.anchor().executionId(), 128))));
            var encoded = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_CREATE_VALUE, operation, body(), deadline);
            return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                    .setPaimonCreate(encoded.envelope()).build();
        }
    }

    static long checked(SourceAuthorityMutationRequest request, Intent intent,
            SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var expected = ByteString.copyFrom(hash(DECLARATION, intent.declaration()));
        if (!receipt.hasPaimonCreate() || !expected.equals(receipt.getPaimonCreate().getDeclarationSha256())) {
            throw invalid("Paimon receipt does not bind the declared SDK schema");
        }
        return receipt.getAppliedRevision();
    }

    /** An authenticated decline. A missing receipt or transport failure cannot produce this result. */
    public static final class Conflict extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        private Conflict(IllegalStateException cause) {
            super("Paimon declaration conflicts with current metadata", cause);
        }
    }

    /** Submit once, resolve an ambiguous response and return the original applied revision. */
    public long create(Intent intent, Instant deadline, MetaCallDeadline workflow) {
        if (!certificate.equals(intent.owner().coordinatorCertificate())) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
        var request = intent.request(route, deadline);
        try {
            return checked(request, intent, SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME));
        } catch (SourceMutation.Declined declined) {
            if (declined.reason() == Reason.CONFLICT) throw new Conflict(declined);
            throw declined;
        }
    }
    /** One validated per-column read decision carried by a Meta restricted schema cut. */
    public record ReadColumn(int fieldId, String name, boolean readable, java.util.Optional<String> mask) {
        public ReadColumn {
            Objects.requireNonNull(mask);
            if (fieldId < 0) throw invalid("Invalid Paimon restricted field ID");
            QualityRuleIntentCodec.identifier(name, MAX_NAME_BYTES);
            if (!readable && mask.isPresent()) throw invalid("Mask on a denied Paimon field");
            mask.ifPresent(SourceBootstrapCodec::policyText);
        }
    }

    /** A Meta-proven restricted row and complete column roster. */
    public record ReadPolicy(java.util.Optional<String> rowFilter, java.util.List<ReadColumn> columns) {
        public ReadPolicy {
            Objects.requireNonNull(rowFilter);
            Objects.requireNonNull(columns);
            columns = java.util.List.copyOf(columns);
            rowFilter.ifPresent(SourceBootstrapCodec::policyText);
            if (columns.isEmpty() || columns.size() > 1024) throw invalid("Invalid Paimon restricted roster");
            int previous = -1;
            var names = new java.util.HashSet<String>();
            for (ReadColumn column : columns) {
                if (column.fieldId() <= previous
                        || !names.add(column.name().toLowerCase(java.util.Locale.ROOT))) {
                    throw invalid("Duplicate or unordered Paimon restricted roster");
                }
                previous = column.fieldId();
            }
        }
    }

    public record Schema(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String schema, String table, UUID uuid, String root, String storageNamespaceSha256,
            ByteString nativeNamespace, long schemaId, String fingerprint, String schemaSha256, byte[] schemaJson,
            String declarationSha256, long authorizationRevision, UUID reference, long schemaRevision,
            java.util.Optional<PaimonPublicationReader.Head> published,
            java.util.Optional<ReadPolicy> readPolicy) {
        public Schema(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
                String schema, String table, UUID uuid, String root, String storageNamespaceSha256,
                ByteString nativeNamespace, long schemaId, String fingerprint, String schemaSha256, byte[] schemaJson,
                String declarationSha256, long authorizationRevision, UUID reference, long schemaRevision,
                java.util.Optional<PaimonPublicationReader.Head> published) {
            this(tenant, actor, catalog, incarnation, catalogRevision, schema, table, uuid, root,
                    storageNamespaceSha256, nativeNamespace, schemaId, fingerprint, schemaSha256, schemaJson,
                    declarationSha256, authorizationRevision, reference, schemaRevision, published,
                    java.util.Optional.empty());
        }

        public Schema {
            org.pangrova.protocol.catalog.PaimonWriteTaskContract.requireReference(reference);
            Objects.requireNonNull(published);
            Objects.requireNonNull(readPolicy);
            if (published.isPresent() && (published.get().applied() <= schemaRevision
                    || published.get().reference().equals(reference))) {
                throw invalid("Paimon publication must follow its original parent");
            }
            digestBytes(fingerprint);
            digestBytes(declarationSha256);
            digestBytes(storageNamespaceSha256);
            schemaJson = schemaJson.clone();
            if (schemaId < 0 || schemaId > 1 || authorizationRevision <= 0 || catalogRevision <= 0
                    || schemaRevision <= 0
                    || !root.endsWith("/pg-" + uuid) || nativeNamespace.isEmpty() || nativeNamespace.size() > 128
                    || schemaJson.length == 0 || schemaJson.length > MAX_SCHEMA_BYTES
                    || !java.util.Arrays.equals(hash(new byte[0], schemaJson), digestBytes(schemaSha256))) {
                throw invalid("Invalid Paimon schema projection");
            }
        }

        public UUID currentReference() {
            return published.map(PaimonPublicationReader.Head::reference).orElse(reference);
        }

        public long parentSnapshot() {
            return published.map(PaimonPublicationReader.Head::snapshot).orElse(0L);
        }

        public long headRevision() {
            return published.map(PaimonPublicationReader.Head::applied).orElse(schemaRevision);
        }

        @Override
        public byte[] schemaJson() { return schemaJson.clone(); }
    }

    /** One actual read cut. It can certify an empty declaration only before any snapshot was published. */
    public static final class Foreground {
        private final Schema schema;
        private final long observedAt;

        private Foreground(Schema schema, long observedAt) {
            this.schema = schema;
            this.observedAt = observedAt;
        }

        public Schema schema() { return schema; }
        public long observedAt() { return observedAt; }
    }

    public Foreground foreground(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String namespace, String table, Instant deadline, MetaCallDeadline workflow) {
        return observe(tenant, actor, catalog, incarnation, catalogRevision, namespace, table,
                SchemaPurpose.READ, 0, deadline, workflow);
    }

    public enum SchemaPurpose { DESCRIBE, ALTER, APPEND, READ }

    /** Resolve one authorized table and its exact SDK schema in a single applied view. */
    public Schema read(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String schema, String table, SchemaPurpose purpose, Instant deadline, MetaCallDeadline workflow) {
        var result = observe(tenant, actor, catalog, incarnation, catalogRevision, schema, table, purpose,
                0, deadline, workflow).schema();
        // Existing published-only callers cannot acquire an empty read without an original foreground owner.
        if (purpose == SchemaPurpose.READ && result.published().isEmpty()) throw invalid("No Paimon publication");
        return result;
    }

    public Schema dataset(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String schema, String table, long snapshot, Instant deadline, MetaCallDeadline workflow) {
        if (snapshot <= 0) throw invalid("Missing retained Paimon version");
        return observe(tenant, actor, catalog, incarnation, catalogRevision, schema, table, SchemaPurpose.READ, snapshot,
                deadline, workflow).schema();
    }

    /** Private bootstrap is a single original INSERT, never a catalog discovery or retained read. */
    public Schema privateIssuer(String tenant,String actor,String catalog,String incarnation,long catalogRevision,
            String schema,String table,String query,Instant deadline,MetaCallDeadline workflow) {
        var id=UUID.fromString(query);
        if(!id.toString().equals(query)||id.version()!=4||id.variant()!=2)throw invalid("Missing enrolled original Paimon writer");
        var result=observe(tenant,actor,catalog,incarnation,catalogRevision,schema,table,SchemaPurpose.APPEND,
                0,null,null,query,deadline,workflow).schema();
        if(result.parentSnapshot()<0 || result.parentSnapshot()>1 || result.published().isPresent()!=(result.parentSnapshot()==1)) throw invalid("Private writer no longer has its original parent");
        return result;
    }

    public PaimonPublicationReader.Original privateIssuerOriginal(Schema row,String query,Instant deadline,MetaCallDeadline workflow) {
        if(row.parentSnapshot()!=1 || row.published().isEmpty() || query==null || !java.util.UUID.fromString(query).toString().equals(query)) {
            throw invalid("Missing enrolled original writer's first native parent");
        }
        return PaimonPublicationReader.read(channel,route,row,false,null,null,query,deadline,workflow);
    }

    /** A private retained declaration has no public table read. The canonical Dataset member is reauthorized by Meta. */
    public Schema privateDataset(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String schema, String table, long snapshot, String owner, Instant deadline, MetaCallDeadline workflow) {
        org.pangrova.common.connector.SnapshotPinTags.requireTrainingDatasetOwnerId(owner);
        if (snapshot <= 0) throw invalid("Missing private Paimon source version");
        return observe(tenant, actor, catalog, incarnation, catalogRevision, schema, table, SchemaPurpose.READ,
                snapshot, null, owner, deadline, workflow).schema();
    }

    public PaimonQueryReaderClient readers() { return new PaimonQueryReaderClient(channel, route); }
    public PaimonQualityReaderClient qualityReaders() { return new PaimonQualityReaderClient(channel, route); }

    public Schema qualityForeground(PaimonQualityReaderClient.Pin pin, Instant deadline, MetaCallDeadline workflow) {
        var original = pin.request().original();
        var row = observe(original.tenant(), original.actor(), original.catalog(), original.incarnation(),
                original.catalogRevision(), original.schema(), original.table(), SchemaPurpose.READ, original.snapshot(),
                null, null, null, null, pin, deadline, workflow).schema();
        if (!row.uuid().equals(original.uuid()) || row.authorizationRevision() != original.authorizationRevision()
                || row.published().isEmpty() || row.parentSnapshot() != original.snapshot()) throw invalid("Wrong original quality pin");
        return row;
    }

    public PaimonPublicationReader.Original qualityForegroundOriginal(PaimonQualityReaderClient.Pin pin, Schema schema,
            Instant deadline, MetaCallDeadline workflow) {
        var original = pin.request().original();
        if (!original.uuid().equals(schema.uuid()) || original.snapshot() != schema.parentSnapshot()
                || original.authorizationRevision() != schema.authorizationRevision()
                || !original.actor().equals(schema.actor()) || !original.tenant().equals(schema.tenant())) {
            throw invalid("Paimon schema does not match original quality pin");
        }
        return PaimonPublicationReader.readQuality(channel, route, schema, pin, deadline, workflow);
    }


    public Schema foreground(PaimonQueryReaderClient.Pin pin, Instant deadline, MetaCallDeadline workflow) {
        var original = pin.request();
        var row = observe(original.tenant(), original.actor(), original.catalog(), original.incarnation(),
                original.catalogRevision(), original.schema(), original.table(), SchemaPurpose.READ, original.snapshot(),
                pin, deadline, workflow).schema();
        if (!row.uuid().equals(original.uuid()) || row.authorizationRevision() != original.authorizationRevision()
                || row.published().isEmpty() || row.parentSnapshot() != original.snapshot()) throw invalid("Wrong Paimon foreground pin");
        return row;
    }

    public PaimonPublicationReader.Original foregroundOriginal(PaimonQueryReaderClient.Pin pin, Schema schema,
            Instant deadline, MetaCallDeadline workflow) {
        var request = pin.request();
        if (!request.uuid().equals(schema.uuid()) || request.snapshot() != schema.parentSnapshot()
                || request.authorizationRevision() != schema.authorizationRevision()
                || !request.actor().equals(schema.actor()) || !request.tenant().equals(schema.tenant())) {
            throw invalid("Paimon schema does not match the queried pin");
        }
        return PaimonPublicationReader.read(channel, route, schema, true, pin, deadline, workflow);
    }

    private Foreground observe(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String schema, String table, SchemaPurpose purpose, long snapshot, Instant deadline, MetaCallDeadline workflow) {
        return observe(tenant, actor, catalog, incarnation, catalogRevision, schema, table, purpose, snapshot, null, deadline, workflow);
    }

    private Foreground observe(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String schema, String table, SchemaPurpose purpose, long snapshot, PaimonQueryReaderClient.Pin pin,
            Instant deadline, MetaCallDeadline workflow) {
        return observe(tenant, actor, catalog, incarnation, catalogRevision, schema, table, purpose, snapshot, pin,
                null, deadline, workflow);
    }

    private Foreground observe(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String schema, String table, SchemaPurpose purpose, long snapshot, PaimonQueryReaderClient.Pin pin, String privateOwner,
            Instant deadline, MetaCallDeadline workflow) {
        return observe(tenant,actor,catalog,incarnation,catalogRevision,schema,table,purpose,snapshot,pin,privateOwner,null,deadline,workflow);
    }

    private Foreground observe(String tenant,String actor,String catalog,String incarnation,long catalogRevision,
            String schema,String table,SchemaPurpose purpose,long snapshot,PaimonQueryReaderClient.Pin pin,String privateOwner,
            String writer,Instant deadline,MetaCallDeadline workflow) {
        return observe(tenant,actor,catalog,incarnation,catalogRevision,schema,table,purpose,snapshot,pin,privateOwner,writer,null,deadline,workflow);
    }

    public Schema privateDatasetCreate(String tenant,String actor,String catalog,String incarnation,long catalogRevision,
            String schema,String table,long snapshot,String owner,String query,Instant deadline,MetaCallDeadline workflow) {
        org.pangrova.common.connector.SnapshotPinTags.requireTrainingDatasetOwnerId(owner);
        var id=UUID.fromString(query);
        if(snapshot!=1 || !id.toString().equals(query) || id.version()!=4 || id.variant()!=2) throw invalid("Invalid original Dataset source");
        return observe(tenant,actor,catalog,incarnation,catalogRevision,schema,table,SchemaPurpose.READ,snapshot,null,
                owner,null,query,deadline,workflow).schema();
    }

    private Foreground observe(String tenant,String actor,String catalog,String incarnation,long catalogRevision,
            String schema,String table,SchemaPurpose purpose,long snapshot,PaimonQueryReaderClient.Pin pin,String privateOwner,
            String writer,String creator,Instant deadline,MetaCallDeadline workflow) {
        return observe(tenant,actor,catalog,incarnation,catalogRevision,schema,table,purpose,snapshot,pin,privateOwner,
                writer,creator,null,deadline,workflow);
    }

    private Foreground observe(String tenant,String actor,String catalog,String incarnation,long catalogRevision,
            String schema,String table,SchemaPurpose purpose,long snapshot,PaimonQueryReaderClient.Pin pin,String privateOwner,
            String writer,String creator,PaimonQualityReaderClient.Pin qualityPin,Instant deadline,MetaCallDeadline workflow) {
        if (qualityPin != null && (pin != null || privateOwner != null || writer != null || creator != null || purpose != SchemaPurpose.READ)) {
            throw invalid("Ambiguous original Paimon quality owner");
        }
        Objects.requireNonNull(purpose);
        workflow.limit(deadline);
        var selector = ManagedPaimonSchemaQuery.newBuilder().setNamespace(schema).setTable(table)
                .setForAlter(purpose == SchemaPurpose.ALTER).setForRead(purpose == SchemaPurpose.READ)
                .setForAppend(purpose == SchemaPurpose.APPEND);
        if (privateOwner != null) selector.setPrivateDatasetOwner(privateOwner);
        if (writer != null) selector.setPrivateIssuerQueryId(writer);
        if (creator != null) selector.setPrivateDatasetCreateQueryId(creator);
        if (qualityPin != null) selector.setQualityReader(qualityPin.selector());
        else if (pin != null) selector.setQueryReader(pin.selector());
        else selector.setRetainedSnapshot(snapshot);
        var request = ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route)
                .setTenant(tenant).setPrincipal(actor).setCatalog(catalog)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setPaimonSchema(selector).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadManagedIcebergCatalogMethod(),
                ReadManagedIcebergCatalogResponse.parser(), MAX_FRAME);
        var response = MetaClient.unary(channel, method, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            if (response.getUnavailable().getReason()
                    == org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.PERMISSION_DENIED) {
                throw new SecurityException("Paimon schema purpose is not authorized");
            }
            throw new IllegalStateException("Paimon schema unavailable");
        }
        var expires = ManagedCatalogObservation.require(route, response, catalog, incarnation,
                catalogRevision, deadline);
        var value = response.getObservation();
        var row = value.getPaimonSchema();
        if (!value.getPresent() || value.getNamespacesCount() != 0 || value.getTablesCount() != 0
                || value.hasVisibleNamespaces() || value.hasVisibleTables() || !value.hasPaimonSchema()
                || !schema.equals(row.getNamespace()) || !table.equals(row.getTable())
                || row.getTableUuid().size() != 2 * Long.BYTES
                || Long.compareUnsigned(row.getSchemaRevision(), value.getApplied().getIndex()) > 0
                || row.getReferenceRevision().size() != 2 * Long.BYTES) {
            throw invalid("Inconsistent Paimon schema observation");
        }
        if (snapshot != 0 && row.getPublication().getSnapshotId() != snapshot) {
            throw invalid("The retained Paimon version differs from the Dataset input");
        }
        if (row.getRawRead() != (purpose == SchemaPurpose.READ)) {
            throw invalid("Missing or unexpected Paimon row authorization");
        }
        // Only a current foreground cut may prove that the original schema is still unpublished.
        // A pin or retained read must always identify a real publication, even with a full ACL.
        if (row.getRawRead() && !row.hasPublication() && (snapshot != 0 || pin != null || qualityPin != null
                || privateOwner != null || writer != null || creator != null)) {
            throw invalid("Missing Paimon publication for retained or issued read");
        }
        java.util.Optional<ReadPolicy> readPolicy = readPolicy(row, purpose);
        if (row.hasPublication() && (purpose == SchemaPurpose.ALTER
                || row.getPublication().getImmutableMembersCount() != 0
                || !row.getPublication().getRequestChunk().isEmpty()
                || row.getPublication().getOrdinal() != 0)) {
            throw invalid("Unexpected Paimon publication detail");
        }
        var id = row.getTableUuid().asReadOnlyByteBuffer();
        var reference = row.getReferenceRevision().asReadOnlyByteBuffer();
        var hex = HexFormat.of();
        workflow.limit(expires);
        return new Foreground(new Schema(tenant, actor, catalog, incarnation, catalogRevision, schema, table,
                new UUID(id.getLong(), id.getLong()), row.getRoot(),
                hex.formatHex(row.getStorageNamespaceSha256().toByteArray()), row.getNativeNamespace(),
                row.getSchemaId(), hex.formatHex(row.getFingerprint().toByteArray()),
                hex.formatHex(row.getSchemaSha256().toByteArray()), row.getSchemaJson().toByteArray(),
                hex.formatHex(row.getDeclarationSha256().toByteArray()), row.getAuthorizationRevision(),
                new UUID(reference.getLong(), reference.getLong()), row.getSchemaRevision(),
                row.hasPublication() ? java.util.Optional.of(PaimonPublicationReader.head(
                        row.getPublication(), value.getApplied().getIndex())) : java.util.Optional.empty(),
                readPolicy), value.getApplied().getIndex());
    }

    static java.util.Optional<ReadPolicy> readPolicy(ManagedPaimonSchemaObservation row, SchemaPurpose purpose) {
        if (!row.hasReadPolicy()) return java.util.Optional.empty();
        if (purpose != SchemaPurpose.READ || !row.getRawRead()) {
            throw invalid("Unexpected Paimon restricted read policy");
        }
        var original = row.getReadPolicy();
        var filter = original.hasRowFilter() ? java.util.Optional.of(original.getRowFilter())
                : java.util.Optional.<String>empty();
        if (original.getColumnsCount() == 0 || original.getColumnsCount() > 1024) {
            throw invalid("Missing Paimon restricted read columns");
        }
        var columns = new java.util.ArrayList<ReadColumn>(original.getColumnsCount());
        for (var column : original.getColumnsList()) {
            long id = Integer.toUnsignedLong(column.getFieldId());
            if (id > Integer.MAX_VALUE) throw invalid("Oversized Paimon restricted field ID");
            var mask = column.hasMask() ? java.util.Optional.of(column.getMask())
                    : java.util.Optional.<String>empty();
            columns.add(new ReadColumn((int) id, column.getName(), column.getReadable(), mask));
        }
        return java.util.Optional.of(new ReadPolicy(filter, columns));
    }

    /** Resolve only the immutable SDK original from a previously selected published head. */
    public PaimonPublicationReader.Original retained(Schema schema, Instant deadline, MetaCallDeadline workflow) {
        return PaimonPublicationReader.read(channel, route, schema, false, deadline, workflow);
    }

    public PaimonPublicationReader.Original datasetOriginal(Schema schema, Instant deadline, MetaCallDeadline workflow) {
        return PaimonPublicationReader.read(channel, route, schema, true, deadline, workflow);
    }

    /** Every continuation carries the same owner. A retired owner cannot finish a cached page. */
    public PaimonPublicationReader.Original privateDatasetOriginal(Schema schema, String owner, Instant deadline,
            MetaCallDeadline workflow) {
        org.pangrova.common.connector.SnapshotPinTags.requireTrainingDatasetOwnerId(owner);
        return PaimonPublicationReader.read(channel, route, schema, true, null, owner, deadline, workflow);
    }

    /** Read the name and current publication together. Only authorized absence can satisfy IF EXISTS. */
    public Optional<PaimonTableRetirement> selectDrop(SourceCatalogIntentCodec.DdlOwner owner, String acceptance,
            String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String schema, String table, long authorizationRevision, Instant deadline, MetaCallDeadline workflow) {
        if (!certificate.equals(owner.coordinatorCertificate())) throw Status.PERMISSION_DENIED.asRuntimeException();
        workflow.limit(deadline);
        var selector = ManagedPaimonDropQuery.newBuilder().setNamespace(schema).setTable(table)
                .setAuthorizationRevision(authorizationRevision).setIncludePublished(true);
        var request = ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route)
                .setTenant(tenant).setPrincipal(actor).setCatalog(catalog)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setPaimonDrop(selector).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadManagedIcebergCatalogMethod(),
                ReadManagedIcebergCatalogResponse.parser(), MAX_FRAME);
        var response = MetaClient.unary(channel, method, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            if (response.getUnavailable().getReason() == Reason.PERMISSION_DENIED) {
                throw new SecurityException("Paimon DROP is not authorized");
            }
            throw new IllegalStateException("Paimon DROP identity unavailable");
        }
        var expires = ManagedCatalogObservation.requirePaimonDrop(route, response, catalog, incarnation,
                catalogRevision, deadline);
        workflow.limit(expires);
        var value = response.getObservation();
        if (!value.getPresent()) return Optional.empty();
        var row = value.getPaimonDrop();
        if (!schema.equals(row.getNamespace()) || !table.equals(row.getTable())
                || row.getTableUuid().size() != 2 * Long.BYTES || authorizationRevision != row.getAuthorizationRevision()
                || row.getSchemaRevision() <= 0
                || Long.compareUnsigned(row.getSchemaRevision(), value.getApplied().getIndex()) > 0) {
            throw invalid("Paimon DROP observation differs from the selected table");
        }
        Optional<PaimonTableRetirement.PublishedHead> published = Optional.empty();
        if (row.hasPublished()) {
            var head = row.getPublished();
            if (head.getPublishedReference().size() != 2 * Long.BYTES
                    || Long.compareUnsigned(head.getAppliedRevision(), value.getApplied().getIndex()) > 0) {
                throw invalid("Paimon DROP publication differs from the selected read view");
            }
            var reference = head.getPublishedReference().asReadOnlyByteBuffer();
            published = Optional.of(new PaimonTableRetirement.PublishedHead(head.getAppliedRevision(),
                    head.getSnapshotId(), new UUID(reference.getLong(), reference.getLong()),
                    SourceAuthorityChecks.digest(head.getPublicationSha256())));
        }
        var id = row.getTableUuid().asReadOnlyByteBuffer();
        return Optional.of(new PaimonTableRetirement(owner, acceptance, tenant, actor, authorizationRevision,
                catalog, schema, table, incarnation, catalogRevision, new UUID(id.getLong(), id.getLong()),
                SourceAuthorityChecks.digest(row.getDeclarationSha256()), row.getSchemaRevision(), published, expires));
    }

    public long dropEmpty(PaimonTableRetirement intent, MetaCallDeadline workflow) {
        if (intent.published().isPresent()) throw invalid("Expected an unpublished Paimon table");
        return retire(intent, workflow);
    }

    public long dropPublished(PaimonTableRetirement intent, MetaCallDeadline workflow) {
        if (intent.published().isEmpty()) throw invalid("Missing Paimon publication for DROP");
        return retire(intent, workflow);
    }

    /** Commit the original name removal once. An unknown response may only resolve that original. */
    private long retire(PaimonTableRetirement intent, MetaCallDeadline workflow) {
        if (!certificate.equals(intent.owner().coordinatorCertificate())) throw Status.PERMISSION_DENIED.asRuntimeException();
        workflow.limit(intent.deadline());
        var request = intent.request(route);
        try {
            var row = SourceMutation.submit(channel, request, intent.deadline(), workflow, MAX_FRAME);
            SourceAuthorityChecks.requireReceipt(request, row);
            boolean published = intent.published().isPresent();
            long selectedRevision = intent.published().map(PaimonTableRetirement.PublishedHead::appliedRevision)
                    .orElse(intent.schemaRevision());
            if (!(published ? row.hasPaimonDropPublishedSha256() : row.hasPaimonDropEmptySha256())
                    || !SourceAuthorityChecks.digestMatches(intent.statementSha256(),
                    published ? row.getPaimonDropPublishedSha256() : row.getPaimonDropEmptySha256())
                    || row.getAppliedRevision() <= selectedRevision) {
                throw invalid("Paimon receipt does not bind the original DROP");
            }
            return row.getAppliedRevision();
        } catch (SourceMutation.Declined declined) {
            if (declined.reason() == Reason.CONFLICT) throw new Conflict(declined);
            throw declined;
        }
    }

    public record AddColumn(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256,
            Schema previous, String column, String fingerprint, byte[] schemaJson) {
        private static final byte[] ADD_DDL = ascii("PANGROVA-META-ORIGINAL-PAIMON-ADD-DDL-V17\0");
        private static final byte[] ADD_OP = ascii("PANGROVA-META-ORIGINAL-PAIMON-ADD-OP-V17\0");
        private static final byte[] EVOLUTION = ascii("PANGROVA-META-PAIMON-EVOLUTION-V17\0");

        public AddColumn {
            Objects.requireNonNull(owner);
            digestBytes(acceptanceSha256);
            digestBytes(fingerprint);
            if (previous.schemaId() != 0 || !column.matches("[A-Za-z_][A-Za-z0-9_]{0,127}")
                    || fingerprint.equals(previous.fingerprint()) || schemaJson.length == 0
                    || schemaJson.length > MAX_SCHEMA_BYTES) {
                throw new IllegalArgumentException("Expected an unpublished Paimon column addition");
            }
            schemaJson = schemaJson.clone();
        }

        @Override
        public byte[] schemaJson() { return schemaJson.clone(); }

        private byte[] evolution() {
            return encode(out -> {
                out.write(digestBytes(previous.declarationSha256()));
                out.writeLong(previous.uuid().getMostSignificantBits());
                out.writeLong(previous.uuid().getLeastSignificantBits());
                text(out, column, 128);
                out.write(digestBytes(fingerprint));
                out.write(hash(new byte[0], schemaJson));
                SourceCatalogIntentCodec.frame(out, schemaJson);
            });
        }

        private byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptanceSha256));
                text(out, previous.tenant(), MAX_NAME_BYTES);
                text(out, previous.actor(), MAX_ACTOR_BYTES);
                out.writeLong(previous.authorizationRevision());
                text(out, previous.catalog(), 1024);
                text(out, previous.schema(), 1024);
                text(out, previous.table(), 1024);
                out.write(evolution());
            });
        }

        public String statementSha256() {
            return HexFormat.of().formatHex(hash(ADD_DDL, body()));
        }

        SourceAuthorityMutationRequest request(ReadRoute route, Instant deadline) {
            var operation = ByteString.copyFrom(hash(ADD_OP,
                    encode(out -> text(out, owner.anchor().executionId(), 128))));
            var encoded = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_ADD_COLUMN_VALUE, operation, body(), deadline);
            return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                    .setPaimonAddColumn(encoded.envelope()).build();
        }
    }

    /** Submit a conditional column addition against the original declaration, without retrying the mutation. */
    public long addColumn(AddColumn intent, Instant deadline, MetaCallDeadline workflow) {
        if (!certificate.equals(intent.owner().coordinatorCertificate())) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
        var request = intent.request(route, deadline);
        try {
            var row = SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME);
            SourceAuthorityChecks.requireReceipt(request, row);
            var expected = ByteString.copyFrom(hash(AddColumn.EVOLUTION, intent.evolution()));
            if (!row.hasPaimonAddColumn() || !expected.equals(row.getPaimonAddColumn().getEvolutionSha256())) {
                throw invalid("Paimon receipt does not bind the column addition");
            }
            return row.getAppliedRevision();
        } catch (SourceMutation.Declined declined) {
            if (declined.reason() == Reason.CONFLICT) throw new Conflict(declined);
            throw declined;
        }
    }
}
