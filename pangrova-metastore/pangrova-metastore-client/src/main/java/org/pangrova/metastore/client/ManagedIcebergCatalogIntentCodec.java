package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Canonical managed Iceberg catalog action body for SourceAuthority command40.
 * Encoding only binds typed namespace/table names and the current metadata
 * location pointer; native metadata JSON, manifests, snapshots and data are
 * never part of this value.
 */
@Internal
public final class ManagedIcebergCatalogIntentCodec {
    private static final int CDC_PUBLICATION = 11;
    private static final int GENERATED_CREATE = 12;
    private static final int GENERATED_APPEND = 13;
    private static final int ORDINARY_CREATE = 17;
    private static final int MAX_DIMENSION = 65_535;
    private static final int MAX_STREAM_BYTES = 48 * 1024;
    private static final int MAX_IDENTIFIER_BYTES = 256;
    private static final int MAX_LOCATION_BYTES = 4096;
    static final int MAX_PROPERTIES = 128;
    private static final int MAX_PROPERTY_BYTES = 1024;
    private static final int MAX_PROPERTY_TOTAL_BYTES = 16 * 1024;
    private static final int PRINTABLE_MIN = 0x20;
    private static final int DELETE = 0x7f;

    private ManagedIcebergCatalogIntentCodec() {}

    public sealed interface Action permits CreateNamespace, AlterNamespace, DropNamespace,
            CreateTable, CommitTable, RenameTable, DropTable, ColumnTag, IndexReference {
        int tag();
        String namespace();
    }

    /** Separate request discriminant; the immutable response is the ordinary successful pointer CAS (action 5). */
    public record IndexReference(String namespace,String table,IndexReferenceObservation original,long verifiedAt) implements Action {
        public IndexReference {
            identifier(namespace,"namespace");identifier(table,"table");
            if(verifiedAt<=original.acknowledgedAt())throw invalid("Incomplete independent reference verification");
        }
        @Override public int tag(){return 5;}
    }

    public record CreateNamespace(String namespace, Map<String, String> properties,
            Optional<DdlPermit> permit) implements Action {
        public CreateNamespace(String namespace, Map<String, String> properties) {
            this(namespace, properties, Optional.empty());
        }

        public CreateNamespace {
            if (permit.filter(p -> p.generated().isPresent() || p.ordinary().isPresent()).isPresent()) throw invalid("Unexpected CREATE origin");
            identifier(namespace, "namespace");
            if (properties.size() > MAX_PROPERTIES) throw invalid("property count");
            properties = Map.copyOf(properties);
            validateProperties(properties);
        }
        @Override public int tag() { return 1; }
    }

    public record AlterNamespace(String namespace, long expectedRevision,
                                 Map<String, String> updates, List<String> removals) implements Action {
        public AlterNamespace {
            identifier(namespace, "namespace");
            if (expectedRevision <= 0) throw invalid("namespace expected revision");
            if (updates.size() > MAX_PROPERTIES) throw invalid("property count");
            if (removals.size() > MAX_PROPERTIES) throw invalid("removal count");
            updates = Map.copyOf(updates);
            removals = List.copyOf(removals);
            validateProperties(updates);
            validateRemovals(removals);
        }
        @Override public int tag() { return 2; }
    }

    public record DropNamespace(String namespace, long expectedRevision) implements Action {
        public DropNamespace {
            identifier(namespace, "namespace");
            if (expectedRevision <= 0) throw invalid("namespace expected revision");
        }
        @Override public int tag() { return 3; }
    }

    /** One exact model cut per distinct dependency, sorted by unsigned UTF-8 name. */
    public record PinnedModelRevision(String name, UUID incarnation, int version, int dimension, String digest) {
        public PinnedModelRevision {
            identifier(name, "model");
            nonZero(incarnation);
            if (version < 0 || dimension < 1 || dimension > MAX_DIMENSION) throw invalid("model version or dimension");
            SourceCatalogIntentCodec.digestBytes(digest);
        }
    }

    public record GeneratedColumns(String declaration, List<PinnedModelRevision> models) {
        public GeneratedColumns {
            SourceCatalogIntentCodec.digestBytes(declaration);
            models = List.copyOf(models);
            if (models.isEmpty() || models.size() > 64) throw invalid("model count");
            byte[] previous = new byte[0];
            for (var model : models) {
                byte[] name = model.name().getBytes(StandardCharsets.UTF_8);
                if (Arrays.compareUnsigned(previous, name) >= 0) throw invalid("model order");
                previous = name;
            }
        }

        private void write(DataOutputStream out) throws IOException {
            out.write(SourceCatalogIntentCodec.digestBytes(declaration));
            out.writeByte(models.size());
            for (var model : models) {
                bounded(out, model.name(), MAX_IDENTIFIER_BYTES);
                uuid(out, model.incarnation());
                out.writeInt(model.version());
                out.writeInt(model.dimension());
                out.write(SourceCatalogIntentCodec.digestBytes(model.digest()));
            }
        }
    }

    /** A generated declaration and its exact native metadata. The first SDK snapshot is created by APPEND. */
    public record GeneratedHead(GeneratedColumns columns, ExactObjectRevision metadata, String sha256,
                                java.util.OptionalLong snapshot, long sequence) {
        private static final long MAX_METADATA_BYTES = 64L * 1024 * 1024;

        public GeneratedHead {
            Objects.requireNonNull(columns);
            new ObjectRef(metadata, sha256).requireLimit(MAX_METADATA_BYTES);
            if (metadata.provider() != StorageType.S3 && metadata.provider() != StorageType.OSS
                    || metadata.scopeSha256().equals("00".repeat(32)) || sha256.equals("00".repeat(32))
                    || (snapshot.isPresent() ? snapshot.getAsLong() <= 0 || sequence <= 0 : sequence != 0)) {
                throw invalid("generated metadata identity");
            }
        }

        private void requireLocation(String uri) {
            if (!StorageObjectScope.canonical(metadata.provider().name().toLowerCase(java.util.Locale.ROOT), uri).getRawPath().equals("/" + metadata.objectKey())) {
                throw invalid("generated metadata location");
            }
        }

        private void write(DataOutputStream out) throws IOException {
            columns.write(out);
            ImmutableRootRefCodec.writeObject(out, new ObjectRef(metadata, sha256));
            out.writeBoolean(snapshot.isPresent());
            if (snapshot.isPresent()) {
                out.writeLong(snapshot.getAsLong());
                out.writeLong(sequence);
            }
        }
    }

    /** The SDK's verified empty ordinary table. No snapshot, generated model or read grant is encoded. */
    public record OrdinaryInitial(ObjectRef metadata, Map<Integer, String> fields) {
        public OrdinaryInitial {
            metadata.requireLimit(64L * 1024 * 1024);
            var original = metadata.revision();
            if (original.provider() != StorageType.S3 && original.provider() != StorageType.OSS
                    || original.scopeSha256().equals("00".repeat(32)) || metadata.contentSha256().equals("00".repeat(32))) {
                throw invalid("ordinary initial metadata identity");
            }
            fields = checkedFields(fields);
        }

        static Map<Integer,String> checkedFields(Map<Integer,String> fields) {
            fields = Map.copyOf(fields);
            if (fields.isEmpty() || fields.size() > 1024 || fields.values().stream().distinct().count() != fields.size()) {
                throw invalid("ordinary initial schema");
            }
            fields.forEach((id, name) -> {
                if (id <= 0) throw invalid("ordinary initial field id");
                identifier(name, "ordinary initial field");
            });
            return fields;
        }

        private void requireLocation(String root, String uri) {
            var provider = metadata.revision().provider().name().toLowerCase(java.util.Locale.ROOT);
            StorageObjectScope.object(provider, root + "/metadata", uri);
            if (!StorageObjectScope.canonical(provider, uri).getRawPath().equals("/" + metadata.revision().objectKey())) {
                throw invalid("ordinary initial metadata location");
            }
        }

        private void write(DataOutputStream out) throws IOException {
            ImmutableRootRefCodec.writeObject(out, metadata);
            writeFields(out, fields);
        }
        static void writeFields(DataOutputStream out, Map<Integer,String> fields) throws IOException {
            out.writeShort(fields.size());
            for (var field : new java.util.TreeMap<>(fields).entrySet()) {
                out.writeInt(field.getKey());
                bounded(out, field.getValue(), MAX_IDENTIFIER_BYTES);
            }
        }
    }

    /** Original foreground owner and the exact accepted SQL event. */
    public record DdlPermit(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256,
                               long authorizationRevision, Optional<GeneratedHead> generated,
                               Optional<OrdinaryInitial> ordinary) {
        public DdlPermit(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256,
                         long authorizationRevision, Optional<GeneratedHead> generated) {
            this(owner, acceptanceSha256, authorizationRevision, generated, Optional.empty());
        }

        public DdlPermit {
            Objects.requireNonNull(ordinary);
            if (ordinary.isPresent() && generated.isPresent()) throw invalid("ambiguous CREATE origin");
            Objects.requireNonNull(generated);
            Objects.requireNonNull(owner);
            SourceCatalogIntentCodec.digestBytes(acceptanceSha256);
            if (authorizationRevision <= 0) throw invalid("DDL authorization revision");
        }

        private void write(DataOutputStream out) throws IOException {
            SourceCatalogIntentCodec.writeOwner(out, owner);
            out.write(SourceCatalogIntentCodec.digestBytes(acceptanceSha256));
            out.writeLong(authorizationRevision);
            if (generated.isPresent()) generated.orElseThrow().write(out);
            if (ordinary.isPresent()) ordinary.orElseThrow().write(out);
        }
    }

    public record CreateTable(String namespace, String table, UUID tableUuid, String location,
                              String metadataLocation, int formatVersion,
                              Optional<DdlPermit> permit) implements Action {
        public CreateTable {
            Objects.requireNonNull(permit);
            identifier(namespace, "namespace");
            identifier(table, "table");
            nonZero(tableUuid);
            checkLocation(location, "location");
            checkLocation(metadataLocation, "metadata location");
            permit.flatMap(DdlPermit::ordinary).ifPresent(head -> {
                if (formatVersion != 2) throw invalid("ordinary initial format");
                head.requireLocation(location, metadataLocation);
            });
            permit.flatMap(DdlPermit::generated).ifPresent(head -> {
                if (head.snapshot().isPresent() || formatVersion != 2) throw invalid("generated initial head");
                StorageObjectScope.object(head.metadata().provider().name().toLowerCase(java.util.Locale.ROOT),
                        location + "/metadata", metadataLocation);
                head.requireLocation(metadataLocation);
            });
            checkFormatVersion(formatVersion);
        }
        @Override public int tag() { return 4; }
    }

    public record StreamCommit(long streamEpoch, long maintenanceTerm, ByteString transcript) {
        public StreamCommit {
            if (streamEpoch < 0 || maintenanceTerm <= 0 || transcript.isEmpty()
                    || transcript.size() > MAX_STREAM_BYTES) {
                throw invalid("invalid CDC publication evidence");
            }
        }
    }

    public record GeneratedAppend(String parent, String policy, GeneratedHead head) {
        public GeneratedAppend {
            SourceCatalogIntentCodec.digestBytes(parent);
            SourceCatalogIntentCodec.digestBytes(policy);
            if (head.snapshot().isEmpty()) throw invalid("missing generated append snapshot");
        }

        private void write(DataOutputStream out) throws IOException {
            out.write(SourceCatalogIntentCodec.digestBytes(parent));
            out.write(SourceCatalogIntentCodec.digestBytes(policy));
            head.write(out);
        }
    }

    public record CommitTable(String namespace, String table, UUID tableUuid, long expectedHeadRevision,
                              String expectedMetadataLocation, int formatVersion,
                              String nextMetadataLocation,
                              Optional<WriteQualityRules.Permit> permit,
                              Optional<StreamCommit> stream, Optional<GeneratedAppend> generated,
                              Optional<String> nativePreparationSha256) implements Action {
        public CommitTable(String namespace, String table, UUID tableUuid, long expectedHeadRevision,
                           String expectedMetadataLocation, int formatVersion, String nextMetadataLocation,
                           Optional<WriteQualityRules.Permit> permit, Optional<StreamCommit> stream,
                           Optional<GeneratedAppend> generated) {
            this(namespace, table, tableUuid, expectedHeadRevision, expectedMetadataLocation, formatVersion,
                    nextMetadataLocation, permit, stream, generated, Optional.empty());
        }

        public CommitTable(String namespace, String table, UUID tableUuid, long expectedHeadRevision,
                           String expectedMetadataLocation, int formatVersion, String nextMetadataLocation,
                           Optional<WriteQualityRules.Permit> permit, Optional<StreamCommit> stream) {
            this(namespace, table, tableUuid, expectedHeadRevision, expectedMetadataLocation,
                    formatVersion, nextMetadataLocation, permit, stream, Optional.empty());
        }

        public CommitTable(String namespace, String table, UUID tableUuid, long expectedHeadRevision,
                           String expectedMetadataLocation, int formatVersion, String nextMetadataLocation,
                           Optional<WriteQualityRules.Permit> permit) {
            this(namespace, table, tableUuid, expectedHeadRevision, expectedMetadataLocation,
                    formatVersion, nextMetadataLocation, permit, Optional.empty());
        }

        public CommitTable {
            Objects.requireNonNull(permit);
            Objects.requireNonNull(nativePreparationSha256);
            if (nativePreparationSha256.isPresent()) {
                var digest = nativePreparationSha256.orElseThrow();
                SourceCatalogIntentCodec.digestBytes(digest);
                if (digest.equals("0".repeat(64)) || permit.isEmpty() || stream.isPresent()
                        || generated.isPresent() || formatVersion != 2) {
                    throw invalid("Native preparation requires its exact ordinary or materialization APPEND permit");
                }
            }
            if (generated.isPresent()) {
                if (permit.isEmpty() || stream.isPresent() || formatVersion != 2) {
                    throw invalid("invalid generated append permit");
                }
                generated.orElseThrow().head().requireLocation(nextMetadataLocation);
            }
            if (stream.isPresent()) {
                var digest = org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                        stream.orElseThrow().transcript().toByteArray());
                if (permit.isEmpty() || !permit.get().original().commitFingerprint().equals(digest)) {
                    throw invalid("CDC evidence does not match exact authorization");
                }
            }
            identifier(namespace, "namespace");
            identifier(table, "table");
            nonZero(tableUuid);
            if (expectedHeadRevision <= 0) throw invalid("expected head revision");
            checkLocation(expectedMetadataLocation, "expected metadata location");
            checkFormatVersion(formatVersion);
            checkLocation(nextMetadataLocation, "next metadata location");
            if (nextMetadataLocation.equals(expectedMetadataLocation)) {
                throw invalid("new metadata location must differ from current location");
            }
        }
        @Override public int tag() { return 5; }
    }

    public record RenameTable(String namespace, String table, UUID tableUuid, long expectedHeadRevision,
                              String expectedMetadataLocation, String newNamespace,
                              String newTable, Optional<DdlPermit> permit) implements Action {
        public RenameTable(String namespace, String table, UUID tableUuid, long expectedHeadRevision,
                            String expectedMetadataLocation, String newNamespace,
                            String newTable) {
            this(namespace, table, tableUuid, expectedHeadRevision, expectedMetadataLocation,
                    newNamespace, newTable, Optional.empty());
        }

        public RenameTable {
            if (permit.filter(p -> p.generated().isPresent() || p.ordinary().isPresent()).isPresent()) throw invalid("Unexpected CREATE origin");
            identifier(namespace, "namespace");
            identifier(table, "table");
            nonZero(tableUuid);
            if (expectedHeadRevision <= 0) throw invalid("expected head revision");
            checkLocation(expectedMetadataLocation, "expected metadata location");
            identifier(newNamespace, "new namespace");
            identifier(newTable, "new table");
            if (namespace.equals(newNamespace) && table.equals(newTable)) {
                throw invalid("rename target equals current name");
            }
        }
        @Override public int tag() { return 6; }
    }

    public record DropTable(String namespace, String table, UUID tableUuid, long expectedHeadRevision,
                            String expectedMetadataLocation, Optional<DdlPermit> permit) implements Action {
        public DropTable(String namespace, String table, UUID tableUuid, long expectedHeadRevision,
                          String expectedMetadataLocation) {
            this(namespace, table, tableUuid, expectedHeadRevision, expectedMetadataLocation, Optional.empty());
        }

        public DropTable {
            if (permit.filter(p -> p.generated().isPresent() || p.ordinary().isPresent()).isPresent()) throw invalid("Unexpected CREATE origin");
            identifier(namespace, "namespace");
            identifier(table, "table");
            nonZero(tableUuid);
            if (expectedHeadRevision <= 0) throw invalid("expected head revision");
            checkLocation(expectedMetadataLocation, "expected metadata location");
        }
        @Override public int tag() { return 7; }
    }

    /** The native pointer and field identity are independently checked at apply. */
    public record ColumnTag(String namespace, String table, UUID tableUuid, long expectedHeadRevision,
            String expectedMetadataLocation, long authorizationRevision, long expectedTagRevision,
            int fieldId, String column, String key, Optional<String> value) implements Action {
        public ColumnTag {
            identifier(namespace, "namespace");
            identifier(table, "table");
            nonZero(tableUuid);
            checkLocation(expectedMetadataLocation, "expected metadata location");
            if (expectedHeadRevision <= 0 || authorizationRevision <= 0 || expectedTagRevision < 0
                    || expectedTagRevision == Long.MAX_VALUE || fieldId < 1) throw invalid("column tag binding");
            identifier(column, "column");
            identifier(key, "tag key");
            value.ifPresent(v -> identifier(v, "tag value"));
        }
        @Override public int tag() { return 9; }
    }

    public record Intent(String coordinatorCertificate, String tenant, String principal,
                         String catalog, String catalogIncarnation, long catalogRevision,
                         Action action) {
        public Intent {
            SourceCatalogIntentCodec.digestBytes(coordinatorCertificate);
            identifier(tenant, "tenant");
            identifier(principal, "principal");
            identifier(catalog, "catalog");
            identifier(catalogIncarnation, "catalog incarnation");
            if (catalogRevision <= 0) throw invalid("catalog revision");
            Objects.requireNonNull(action, "action");
            if (proof(action).filter(p -> !coordinatorCertificate.equals(p.owner().coordinatorCertificate()))
                    .isPresent()) {
                throw invalid("DDL owner belongs to another issuer");
            }
            requireCommitTarget(action, coordinatorCertificate, tenant, principal,
                    catalog, catalogIncarnation, catalogRevision);
        }

        private static void requireCommitTarget(Action action, String coordinatorCertificate,
                String tenant, String principal, String catalog, String catalogIncarnation, long catalogRevision) {
            if (action instanceof IndexReference ref && (!coordinatorCertificate.equals(ref.original().writer().certificate())
                    || catalogRevision != ref.original().draft().catalogRevision())) {
                throw invalid("Native reference belongs to another physical writer or catalog revision");
            }
            if (action instanceof CommitTable commit && commit.permit().isPresent()) {
                var original = commit.permit().orElseThrow().original();
                var scope = original.scope();
                if (!tenant.equals(scope.tenant()) || !principal.equals(scope.principal())
                        || !catalog.equals(scope.catalog()) || !catalogIncarnation.equals(scope.catalogIncarnation())
                        || catalogRevision != original.catalogRevision()
                        || !coordinatorCertificate.equals(original.owner().coordinatorCertificate())
                        || !commit.namespace().equals(scope.schema()) || !commit.table().equals(scope.table())
                        || !commit.tableUuid().equals(scope.tableUuid())
                        || commit.expectedHeadRevision() != original.expectedHeadRevision()) {
                    throw invalid("managed write evidence belongs to another target or issuer");
                }
            }
        }
    }

    private static Optional<DdlPermit> proof(Action action) {
        if (action instanceof CreateNamespace schema) return schema.permit();
        if (action instanceof CreateTable create) return create.permit();
        if (action instanceof RenameTable rename) return rename.permit();
        if (action instanceof DropTable drop) return drop.permit();
        return Optional.empty();
    }

    public static DdlPermit ddlPermit(Intent intent) {
        return proof(intent.action()).orElseThrow(() -> invalid("Missing DDL statement"));
    }

    /** Bind the actual SDK pointer or the exact source head and destination to the accepted query. */
    public static String ddlStatementSha256(Intent intent) {
        var permit = ddlPermit(intent);
        if (permit.ordinary().isPresent() && intent.action() instanceof CreateTable create) {
            var original = permit.ordinary().orElseThrow().metadata();
            var unsignedVersion = new DdlPermit(permit.owner(), permit.acceptanceSha256(),
                    permit.authorizationRevision(), Optional.empty());
            var prepared = new Intent(intent.coordinatorCertificate(), intent.tenant(), intent.principal(),
                    intent.catalog(), intent.catalogIncarnation(), intent.catalogRevision(),
                    new CreateTable(create.namespace(), create.table(), create.tableUuid(), create.location(),
                            create.metadataLocation(), create.formatVersion(), Optional.of(unsignedVersion)));
            var rev = original.revision();
            return new OrdinaryIcebergSeedClient.Intent(prepared, new TransferTarget(rev.provider(),
                    rev.scopeSha256(), rev.objectKey(), rev.sizeBytes(), original.contentSha256()),
                    permit.ordinary().orElseThrow().fields()).statementSha256();
        }
        byte[] domain = (intent.action() instanceof CreateTable
                ? "PANGROVA-META-ORIGINAL-ICEBERG-CREATE-DDL-V17\0"
                : "PANGROVA-META-ORIGINAL-ICEBERG-LIFECYCLE-DDL-V17\0").getBytes(StandardCharsets.US_ASCII);
        byte[] body = SourceCatalogIntentCodec.encode(out -> write(out, intent));
        return java.util.HexFormat.of().formatHex(SourceCatalogIntentCodec.hash(domain, body));
    }

    public static EncodedIntent original(Intent intent, ByteString operation, Instant deadline) {
        byte[] body = SourceCatalogIntentCodec.encode(out -> write(out, intent));
        return SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_MANAGED_ICEBERG_VALUE, operation, body, deadline);
    }

    static void write(DataOutputStream out, Intent intent) throws IOException {
        out.write(SourceCatalogIntentCodec.digestBytes(intent.coordinatorCertificate()));
        bounded(out, intent.tenant(), MAX_IDENTIFIER_BYTES);
        bounded(out, intent.principal(), MAX_IDENTIFIER_BYTES);
        bounded(out, intent.catalog(), MAX_IDENTIFIER_BYTES);
        bounded(out, intent.catalogIncarnation(), MAX_IDENTIFIER_BYTES);
        out.writeLong(intent.catalogRevision());
        writeAction(out, intent.action());
    }

    private static void writePermit(DataOutputStream out, WriteQualityRules.Permit permit) throws IOException {
        var original = permit.original();
        SourceCatalogIntentCodec.writeOwner(out, original.owner());
        out.write(SourceCatalogIntentCodec.digestBytes(original.acceptanceSha256()));
        out.writeLong(original.scope().authorizationRevision());
        out.write(SourceCatalogIntentCodec.digestBytes(original.commitFingerprint()));
        out.writeLong(permit.ruleRevision());
        out.writeBoolean(permit.proof().isPresent());
        if (permit.proof().isPresent()) {
            var proof = permit.proof().orElseThrow();
            out.write(SourceCatalogIntentCodec.digestBytes(proof.eventSha256()));
            out.writeLong(proof.appliedRevision());
            out.write(SourceCatalogIntentCodec.digestBytes(proof.contentSha256()));
            out.write(SourceCatalogIntentCodec.digestBytes(proof.sourceSha256()));
        }
    }

    private static void writeCommit(DataOutputStream out, CommitTable a) throws IOException {
        bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
        bounded(out, a.table(), MAX_IDENTIFIER_BYTES);
        uuid(out, a.tableUuid());
        out.writeLong(a.expectedHeadRevision());
        writeLocation(out, a.expectedMetadataLocation());
        out.writeByte(a.formatVersion());
        writeLocation(out, a.nextMetadataLocation());
        if (a.permit().isPresent()) writePermit(out, a.permit().orElseThrow());
        if (a.nativePreparationSha256().isPresent()) {
            out.write(SourceCatalogIntentCodec.digestBytes(a.nativePreparationSha256().orElseThrow()));
        }
        if (a.generated().isPresent()) a.generated().orElseThrow().write(out);
        if (a.stream().isPresent()) {
            var stream = a.stream().orElseThrow();
            out.writeLong(stream.streamEpoch());
            out.writeLong(stream.maintenanceTerm());
            out.writeShort(stream.transcript().size());
            out.write(stream.transcript().toByteArray());
        }
    }

    private static void writeAction(DataOutputStream out, Action action) throws IOException {
        if (action instanceof CreateTable create && create.permit().isPresent()) {
            var origin = create.permit().orElseThrow();
            out.writeByte(origin.ordinary().isPresent() ? ORDINARY_CREATE
                    : origin.generated().isPresent() ? GENERATED_CREATE : 10);
        } else if (action instanceof CreateNamespace schema && schema.permit().isPresent()) {
            out.writeByte(16);
        } else if (action instanceof RenameTable rename && rename.permit().isPresent()) {
            out.writeByte(14);
        } else if (action instanceof DropTable drop && drop.permit().isPresent()) {
            out.writeByte(15);
        } else if (action instanceof IndexReference) {out.writeByte(19);
        } else if (action instanceof CommitTable commit && commit.nativePreparationSha256().isPresent()) {
            out.writeByte(18);
        } else if (action instanceof CommitTable commit && commit.stream().isPresent()) {
            out.writeByte(CDC_PUBLICATION);
        } else if (action instanceof CommitTable commit && commit.generated().isPresent()) {
            out.writeByte(GENERATED_APPEND);
        } else {
            out.writeByte(action instanceof CommitTable c && c.permit().isPresent() ? 8 : action.tag());
        }
        writeBody(out, action);
        var evidence = proof(action);
        if (evidence.isPresent()) evidence.orElseThrow().write(out);
    }

    private static void writeBody(DataOutputStream out, Action action) throws IOException {
        if (action instanceof CreateNamespace a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            writeProperties(out, a.properties());
        } else if (action instanceof AlterNamespace a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            out.writeLong(a.expectedRevision());
            writeProperties(out, a.updates());
            List<String> removals = sortedRemovals(a.removals());
            if (removals.size() > MAX_PROPERTIES) throw invalid("removal count");
            out.writeShort(removals.size());
            for (String removal : removals) {
                bounded(out, removal, MAX_IDENTIFIER_BYTES);
            }
        } else if (action instanceof DropNamespace a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            out.writeLong(a.expectedRevision());
        } else if (action instanceof CreateTable a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.table(), MAX_IDENTIFIER_BYTES);
            uuid(out, a.tableUuid());
            writeLocation(out, a.location());
            writeLocation(out, a.metadataLocation());
            out.writeByte(a.formatVersion());
        } else if(action instanceof IndexReference a){
            bounded(out,a.namespace(),MAX_IDENTIFIER_BYTES);bounded(out,a.table(),MAX_IDENTIFIER_BYTES);
            var o=a.original();var d=o.draft();o.owner(out);out.writeBoolean(d.attach());
            out.writeLong(d.tableUuid().getMostSignificantBits());out.writeLong(d.tableUuid().getLeastSignificantBits());
            out.writeLong(d.headRevision());out.writeLong(a.verifiedAt());out.write(SourceCatalogIntentCodec.digestBytes(o.originalSha256()));
            bounded(out,d.previousUri(),MAX_LOCATION_BYTES);bounded(out,d.targetUri(),MAX_LOCATION_BYTES);
        } else if (action instanceof CommitTable a) {
            writeCommit(out, a);
        } else if (action instanceof RenameTable a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.table(), MAX_IDENTIFIER_BYTES);
            uuid(out, a.tableUuid());
            out.writeLong(a.expectedHeadRevision());
            writeLocation(out, a.expectedMetadataLocation());
            bounded(out, a.newNamespace(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.newTable(), MAX_IDENTIFIER_BYTES);
        } else if (action instanceof ColumnTag a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.table(), MAX_IDENTIFIER_BYTES);
            uuid(out, a.tableUuid());
            out.writeLong(a.expectedHeadRevision());
            writeLocation(out, a.expectedMetadataLocation());
            out.writeLong(a.authorizationRevision());
            out.writeLong(a.expectedTagRevision());
            out.writeInt(a.fieldId());
            bounded(out, a.column(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.key(), MAX_IDENTIFIER_BYTES);
            out.writeBoolean(a.value().isPresent());
            if (a.value().isPresent()) bounded(out, a.value().orElseThrow(), MAX_IDENTIFIER_BYTES);
        } else if (action instanceof DropTable a) {
            bounded(out, a.namespace(), MAX_IDENTIFIER_BYTES);
            bounded(out, a.table(), MAX_IDENTIFIER_BYTES);
            uuid(out, a.tableUuid());
            out.writeLong(a.expectedHeadRevision());
            writeLocation(out, a.expectedMetadataLocation());
        } else {
            throw invalid("action");
        }
    }

    private static void uuid(DataOutputStream out, UUID value) throws IOException {
        out.writeLong(value.getMostSignificantBits());
        out.writeLong(value.getLeastSignificantBits());
    }

    private static void writeProperties(DataOutputStream out, Map<String, String> properties) throws IOException {
        List<Map.Entry<String, String>> entries = new ArrayList<>(properties.entrySet());
        entries.sort((left, right) -> Arrays.compareUnsigned(
                left.getKey().getBytes(StandardCharsets.UTF_8),
                right.getKey().getBytes(StandardCharsets.UTF_8)));
        out.writeShort(entries.size());
        for (Map.Entry<String, String> entry : entries) {
            bounded(out, entry.getKey(), MAX_PROPERTY_BYTES);
            bounded(out, entry.getValue(), MAX_PROPERTY_BYTES);
        }
    }

    private static void writeLocation(DataOutputStream out, String value) throws IOException {
        byte[] bytes = boundedBytes(value, MAX_LOCATION_BYTES, "location");
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    private static void bounded(DataOutputStream out, String value, int max) throws IOException {
        byte[] bytes = boundedBytes(value, max, "text");
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    // Unpaired surrogates would silently become replacement bytes and change the signed intent.
    private static boolean validText(String value, int max) {
        return value != null && value.length() <= max && !value.isBlank()
                && value.codePoints().noneMatch(c -> c < PRINTABLE_MIN || c == DELETE
                        || (c >= Character.MIN_SURROGATE && c <= Character.MAX_SURROGATE));
    }

    private static byte[] boundedBytes(String value, int max, String name) {
        if (!validText(value, max)) throw invalid(name);
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > max) throw invalid(name);
        return bytes;
    }

    static boolean validIdentifier(String value) {
        return validText(value, MAX_IDENTIFIER_BYTES) && !value.equals("*")
                && value.getBytes(StandardCharsets.UTF_8).length <= MAX_IDENTIFIER_BYTES;
    }

    static boolean validLocation(String value) {
        return validText(value, MAX_LOCATION_BYTES)
                && value.getBytes(StandardCharsets.UTF_8).length <= MAX_LOCATION_BYTES;
    }

    private static void identifier(String value, String name) {
        if (!validIdentifier(value)) throw invalid(name);
    }

    private static void checkLocation(String value, String name) {
        if (!validLocation(value)) throw invalid(name);
    }

    private static void checkFormatVersion(int value) {
        if (value < 1 || value > 3) throw invalid("format version");
    }

    private static void nonZero(UUID value) {
        if (value == null || (value.getMostSignificantBits() == 0 && value.getLeastSignificantBits() == 0)) {
            throw invalid("table UUID");
        }
    }

    static void validateProperties(Map<String, String> properties) {
        if (properties.size() > MAX_PROPERTIES) throw invalid("property count");
        int total = 0;
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            total += boundedBytes(entry.getKey(), MAX_PROPERTY_BYTES, "property key").length;
            total += boundedBytes(entry.getValue(), MAX_PROPERTY_BYTES, "property value").length;
            if (total > MAX_PROPERTY_TOTAL_BYTES) throw invalid("property total bytes");
        }
    }

    private static void validateRemovals(List<String> removals) {
        if (removals.size() > MAX_PROPERTIES) throw invalid("removal count");
        for (String removal : removals) {
            identifier(removal, "removal");
        }
    }

    private static List<String> sortedRemovals(List<String> removals) {
        List<String> sorted = new ArrayList<>(removals);
        sorted.sort((left, right) -> Arrays.compareUnsigned(
                left.getBytes(StandardCharsets.UTF_8), right.getBytes(StandardCharsets.UTF_8)));
        for (int i = 1; i < sorted.size(); i++) {
            if (sorted.get(i - 1).equals(sorted.get(i))) throw invalid("duplicate removal");
        }
        return sorted;
    }

    static boolean validReceiptRevisions(long namespaceRevision, long headRevision) {
        // Namespace-only actions carry a zero head. Table actions match a positive head below.
        return namespaceRevision > 0 && headRevision >= 0;
    }

    static boolean matches(Action action, int actualTag, String catalog, String expectedCatalog,
                           String namespace, String table, String tableUuid, long namespaceRevision,
                           long headRevision, String metadataLocation) {
        if (actualTag != action.tag() || !catalog.equals(expectedCatalog)
                || !namespace.equals(action.namespace())
                || !validReceiptRevisions(namespaceRevision, headRevision)) return false;
        if (table.isEmpty()) {
            return zeroUuid(tableUuid) && headRevision == 0 && metadataLocation.isEmpty()
                    && matchesNamespace(action, namespaceRevision);
        }
        return !zeroUuid(tableUuid) && matchesTable(action, table, tableUuid, headRevision, metadataLocation);
    }

    private static boolean matchesNamespace(Action action, long revision) {
        if (action instanceof CreateNamespace) return revision == 1;
        if (action instanceof AlterNamespace alter) {
            return SourceAuthorityChecks.nextRevision(alter.expectedRevision(), revision);
        }
        return action instanceof DropNamespace drop && revision == drop.expectedRevision();
    }

    private static boolean matchesTable(Action action, String table, String uuid, long head, String location) {
        if(action instanceof IndexReference ref){var d=ref.original().draft();
            return table.equals(ref.table())&&uuid.equals(uuidHex(d.tableUuid()))&&SourceAuthorityChecks.nextRevision(d.headRevision(),head)&&location.equals(d.targetUri());}

        if (action instanceof CreateTable create) {
            return table.equals(create.table()) && uuid.equals(uuidHex(create.tableUuid()))
                    && head == 1 && location.equals(create.metadataLocation());
        }
        if (action instanceof CommitTable commit) {
            return table.equals(commit.table()) && uuid.equals(uuidHex(commit.tableUuid()))
                    && SourceAuthorityChecks.nextRevision(commit.expectedHeadRevision(), head)
                    && location.equals(commit.nextMetadataLocation());
        }
        if (action instanceof ColumnTag tag) {
            return table.equals(tag.table()) && uuid.equals(uuidHex(tag.tableUuid()))
                    && tag.expectedHeadRevision() == head && location.equals(tag.expectedMetadataLocation());
        }
        return matchesRenameOrDrop(action, table, uuid, head, location);
    }

    private static boolean matchesRenameOrDrop(Action action, String table, String uuid, long head, String location) {
        if (action instanceof RenameTable rename) {
            return table.equals(rename.table()) && uuid.equals(uuidHex(rename.tableUuid()))
                    && location.equals(rename.expectedMetadataLocation())
                    && SourceAuthorityChecks.nextRevision(rename.expectedHeadRevision(), head);
        }
        return action instanceof DropTable drop && table.equals(drop.table()) && uuid.equals(uuidHex(drop.tableUuid()))
                && head == drop.expectedHeadRevision() && location.isEmpty();
    }

    private static boolean zeroUuid(String value) {
        return value.isEmpty() || "00000000-0000-0000-0000-000000000000".equals(value);
    }

    static String uuidHex(UUID value) {
        return value.toString();
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException("Invalid managed Iceberg catalog intent: " + message);
    }
}
