package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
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
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Declares a Paimon schema in Meta. Does not authorize data writes or publish snapshots. */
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
    public record Schema(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String schema, String table, UUID uuid, String root, String storageNamespaceSha256,
            ByteString nativeNamespace, long schemaId, String fingerprint, String schemaSha256, byte[] schemaJson,
            String declarationSha256, long authorizationRevision, UUID reference, long schemaRevision) {
        public Schema {
            org.pangrova.protocol.catalog.PaimonWriteTaskContract.requireReference(reference);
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

        @Override
        public byte[] schemaJson() { return schemaJson.clone(); }
    }

    public enum SchemaPurpose { DESCRIBE, ALTER, APPEND }

    /** Resolve one authorized table and its exact SDK schema in a single applied view. */
    public Schema read(String tenant, String actor, String catalog, String incarnation, long catalogRevision,
            String schema, String table, SchemaPurpose purpose, Instant deadline, MetaCallDeadline workflow) {
        Objects.requireNonNull(purpose);
        workflow.limit(deadline);
        var request = ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route)
                .setTenant(tenant).setPrincipal(actor).setCatalog(catalog)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
                .setPaimonSchema(ManagedPaimonSchemaQuery.newBuilder().setNamespace(schema).setTable(table)
                        .setForAlter(purpose == SchemaPurpose.ALTER)
                        .setForAppend(purpose == SchemaPurpose.APPEND)).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadManagedIcebergCatalogMethod(),
                ReadManagedIcebergCatalogResponse.parser(), MAX_FRAME);
        var response = MetaClient.unary(channel, method, request, MAX_FRAME, workflow);
        if (response.hasUnavailable()) throw new IllegalStateException("Paimon schema unavailable");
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
        var id = row.getTableUuid().asReadOnlyByteBuffer();
        var reference = row.getReferenceRevision().asReadOnlyByteBuffer();
        var hex = HexFormat.of();
        workflow.limit(expires);
        return new Schema(tenant, actor, catalog, incarnation, catalogRevision, schema, table,
                new UUID(id.getLong(), id.getLong()), row.getRoot(),
                hex.formatHex(row.getStorageNamespaceSha256().toByteArray()), row.getNativeNamespace(),
                row.getSchemaId(), hex.formatHex(row.getFingerprint().toByteArray()),
                hex.formatHex(row.getSchemaSha256().toByteArray()), row.getSchemaJson().toByteArray(),
                hex.formatHex(row.getDeclarationSha256().toByteArray()), row.getAuthorizationRevision(),
                new UUID(reference.getLong(), reference.getLong()), row.getSchemaRevision());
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
