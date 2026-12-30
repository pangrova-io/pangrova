package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Source;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Scope;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** One SQL statement controls one materialization incarnation in the selected source generation. */
@Internal
public final class MaterializationDefinitionClient extends SourceObjectTransfer<MaterializationDefinitionClient.Intent,
        SourceObjectTransfer.Action> {
    private static final int MAX_LOCATION = 4096;
    private static final String INTERNAL_SCHEMA = "__pangrova_materializations";
    private static final int MAX_BYTES = 1024 * 1024;
    private static final int MAX_SOURCES = 512;
    private static final int MAX_IDENTIFIER = 256;
    private static final int MAX_TEXT = 1024;
    private static final int ID_BYTES = 16;
    private static final String INVALID = "Invalid materialization definition";

    MaterializationDefinitionClient(Channel channel, MetaRoute route, String leaf) {
        super(channel, route, leaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_SEMANTIC_DEFINITION_PROVIDER,
                SourceAuthorityEntered.Kind.MATERIALIZATION);
    }

    public sealed interface Operation permits Draft, Change, Refresh, Seed {}

    /** Private metadata destination before any object version has been issued. */
    public record Seed(String definitionSha256, List<Long> sourceHeads,
            ManagedIcebergCatalogIntentCodec.CreateTable prepared, ExactObjectRevision.Target target,
            String digest) implements Operation {
        public Seed {
            if (!prepared.namespace().equals(INTERNAL_SCHEMA) || prepared.permit().isEmpty()
                    || !prepared.metadataLocation().startsWith(prepared.location().replaceFirst("/+$", "")
                            + "/metadata/")) {
                throw invalid(INVALID);
            }
            org.pangrova.common.file.StorageObjectScope.object(
                    "s3", prepared.location(), prepared.metadataLocation());
            if (target.provider() != org.pangrova.common.enums.StorageType.S3
                    || target.sizeBytes() <= 0 || target.sizeBytes() > MAX_BYTES
                    || !target.matchesUri(org.pangrova.common.file.StorageObjectScope.canonical(
                            "s3", prepared.metadataLocation()))) {
                throw invalid(INVALID);
            }
            digestBytes(definitionSha256);
            digestBytes(digest);
            sourceHeads = List.copyOf(sourceHeads);
            if (sourceHeads.isEmpty() || sourceHeads.stream().anyMatch(head -> head <= 0)) {
                throw invalid(INVALID);
            }
        }

        ObjectTarget destination() {
            return new ObjectTarget(target, digest);
        }

        void requireOriginal(TransferObject metadata) {
            destination().requireMatches(metadata.reference(), MAX_BYTES);
        }
    }

    /** Source heads are in the same order as the original definition's stable dependencies. */
    public record Refresh(String definitionSha256, List<Long> sourceHeads,
            ManagedIcebergCatalogIntentCodec.CreateTable prepared, TransferObject metadata) implements Operation {
        public Refresh {
            sourceHeads = seedOf(definitionSha256, sourceHeads, prepared, metadata).sourceHeads();
        }

        private static Seed seedOf(String definition, List<Long> heads,
                ManagedIcebergCatalogIntentCodec.CreateTable table, TransferObject metadata) {
            var revision = metadata.revision();
            return new Seed(definition, heads, table, new ExactObjectRevision.Target(
                    revision.provider(), revision.scopeSha256(), revision.objectKey(), revision.sizeBytes()),
                    metadata.contentSha256());
        }

        Seed seed() {
            return seedOf(definitionSha256, sourceHeads, prepared, metadata);
        }
    }

    /** Deterministic physical identity for the single admitted foreground execution. */
    public static String candidate(String executionId) {
        return org.pangrova.protocol.catalog.MaterializationTaskContract.candidate(executionId);
    }

    public record Draft(ExactObjectRevision.Target target, String digest, ProviderActor actor) implements Operation {
        public Draft {
            Objects.requireNonNull(actor);
            digestBytes(digest);
            if (target.sizeBytes() <= 0 || target.sizeBytes() > MAX_BYTES) throw invalid(INVALID);
        }
    }

    public sealed interface Change extends Operation, Action permits Control, SetTargetLag {
        String name();
    }

    /** Alter only the schedule objective. The original query and the active generation stay sealed. */
    public record SetTargetLag(long millis) implements Change {
        public SetTargetLag {
            if (millis < 1 || millis > Duration.ofDays(365).toMillis()) throw invalid(INVALID);
        }
        @Override public String name() { return "SET TARGET_LAG"; }
        @Override public int tag() { return 9; }
    }

    public enum Control implements Change {
        SUSPEND(6), RESUME(7), DROP(8);
        private final int tag;

        Control(int tag) { this.tag = tag; }
        @Override public int tag() { return tag; }
    }

    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, Scope scope,
                         Name name, String catalogIncarnation, long catalogRevision, UUID incarnation,
                         boolean dynamicTable, List<Source> sources, long epoch, Operation operation,
                         OptionalLong initialLagMillis, Optional<String> bootstrapCreateSha256)
            implements Original {
        public Intent {
            digestBytes(acceptanceSha256);
            Objects.requireNonNull(scope);
            sources = List.copyOf(sources);
            Objects.requireNonNull(operation);
            Objects.requireNonNull(initialLagMillis);
            Objects.requireNonNull(bootstrapCreateSha256);
            bootstrapCreateSha256.ifPresent(SourceCatalogIntentCodec::digestBytes);
            if (sources.isEmpty() || sources.size() > MAX_SOURCES
                    || catalogRevision <= 0 || incarnation.equals(new UUID(0, 0)) || epoch < 0
                    || (initialLagMillis.isPresent() && (!(operation instanceof Draft) || epoch != 0
                            || initialLagMillis.getAsLong() <= 0
                            || initialLagMillis.getAsLong() > Duration.ofDays(365).toMillis()))
                    || (bootstrapCreateSha256.isPresent() && (epoch != 1
                            || !(operation instanceof Seed || operation instanceof Refresh)
                            || !candidate(owner.anchor().executionId()).endsWith(HexFormat.of().formatHex(uuid(incarnation)))))
                    || (operation instanceof Change && epoch == 0)
                    || (operation instanceof Seed seed && (epoch == 0 || seed.sourceHeads().size() != sources.size()))
                    || (operation instanceof Refresh r && (epoch == 0 || r.sourceHeads().size() != sources.size()))
                    || (operation instanceof Draft d && d.actor().certificate()
                            .equals(owner.coordinatorCertificate()))) {
                throw invalid(INVALID);
            }
        }

        public Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, Scope scope,
                      Name name, String catalogIncarnation, long catalogRevision, UUID incarnation,
                      boolean dynamicTable, List<Source> sources, long epoch, Operation operation) {
            this(owner, acceptanceSha256, scope, name, catalogIncarnation, catalogRevision, incarnation,
                    dynamicTable, sources, epoch, operation, OptionalLong.empty());
        }

        public Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, Scope scope,
                      Name name, String catalogIncarnation, long catalogRevision, UUID incarnation,
                      boolean dynamicTable, List<Source> sources, long epoch, Operation operation,
                      OptionalLong initialLagMillis) {
            this(owner, acceptanceSha256, scope, name, catalogIncarnation, catalogRevision, incarnation,
                    dynamicTable, sources, epoch, operation, initialLagMillis, Optional.empty());
        }

        /** Match the write gate to this SQL admission's sole private target. */
        public void requireWriteTarget(WriteQualityRules.Original gate) {
            var target = gate.scope();
            if (!(operation instanceof Refresh refresh)
                    || !owner.equals(gate.owner()) || !acceptanceSha256.equals(gate.acceptanceSha256())
                    || !scope.tenant().equals(target.tenant()) || !scope.principal().equals(target.principal())
                    || scope.authorizationRevision() != target.authorizationRevision()
                    || catalogRevision != gate.catalogRevision() || !name.catalog().equals(target.catalog())
                    || !catalogIncarnation.equals(target.catalogIncarnation())
                    || !refresh.prepared().namespace().equals(target.schema())
                    || !refresh.prepared().table().equals(target.table())
                    || !refresh.prepared().tableUuid().equals(target.tableUuid())
                    || gate.expectedHeadRevision() != 1) {
                throw new SecurityException("Private write differs from its authorized materialization");
            }
        }

        private void writeCandidate(java.io.DataOutputStream out, ManagedIcebergCatalogIntentCodec.CreateTable row)
                throws java.io.IOException {
            var permit = new ManagedIcebergCatalogIntentCodec.DdlPermit(owner, acceptanceSha256,
                    scope.authorizationRevision(), java.util.Optional.empty());
            if (!row.permit().orElseThrow().equals(permit)
                    || !row.table().equals(candidate(owner.anchor().executionId()))
                    || sources.stream().anyMatch(source -> row.tableUuid().equals(source.tableUuid()))) {
                throw invalid(INVALID);
            }
            text(out, scope.tenant(), MAX_IDENTIFIER);
            text(out, name.catalog(), MAX_IDENTIFIER);
            text(out, catalogIncarnation, MAX_IDENTIFIER);
            text(out, row.namespace(), MAX_IDENTIFIER);
            text(out, row.table(), MAX_IDENTIFIER);
            out.writeLong(catalogRevision);
            out.write(uuid(row.tableUuid()));
            text(out, row.location(), MAX_LOCATION);
            text(out, row.metadataLocation(), MAX_LOCATION);
            out.writeBoolean(false);
            out.writeByte(row.formatVersion());
            out.writeLong(1);
        }

        /** Attach the exact acknowledged version without changing any part of the admitted seed. */
        public Intent withMetadata(TransferObject metadata) {
            if (!(operation instanceof Seed seed)) throw invalid(INVALID);
            seed.requireOriginal(metadata);
            return new Intent(owner, acceptanceSha256, scope, name, catalogIncarnation, catalogRevision,
                    incarnation, dynamicTable, sources, epoch, new Refresh(
                            seed.definitionSha256(), seed.sourceHeads(), seed.prepared(), metadata),
                    OptionalLong.empty(), bootstrapCreateSha256);
        }

        private void writeBase(java.io.DataOutputStream out, Seed seed) throws java.io.IOException {
            writeIdentity(out, this);
            out.write(digestBytes(seed.definitionSha256()));
            for (long head : seed.sourceHeads()) out.writeLong(head);
            writeCandidate(out, seed.prepared());
        }

        byte[] seedBody() {
            Seed seed;
            if (operation instanceof Seed planned) {
                seed = planned;
            } else if (operation instanceof Refresh refresh) {
                seed = refresh.seed();
            } else {
                throw invalid(INVALID);
            }
            return SourceCatalogIntentCodec.encode(out -> {
                writeBase(out, seed);
                out.write(ImmutableRootRefCodec.encodeTarget(seed.destination(), MAX_BYTES));
                writeBootstrap(out);
            });
        }

        private byte[] refreshBody() {
            if (!(operation instanceof Refresh refresh)) throw invalid(INVALID);
            return SourceCatalogIntentCodec.encode(out -> {
                writeBase(out, refresh.seed());
                refresh.metadata().encodeTo(out);
                writeBootstrap(out);
            });
        }

        private void writeBootstrap(java.io.DataOutputStream out) throws java.io.IOException {
            if (bootstrapCreateSha256.isPresent()) {
                out.writeByte(0x7e);
                out.write(digestBytes(bootstrapCreateSha256.orElseThrow()));
            }
        }

        /** The subject remains the original CREATE, while each seed has its own immutable operation hash. */
        public String subjectStatementSha256() {
            return bootstrapCreateSha256.orElseGet(this::statementSha256);
        }

        private ByteString refreshId() {
            return ByteString.copyFrom(hash(ascii("PANGROVA-META-MATERIALIZATION-REFRESH-V17\0"), refreshBody()));
        }

        public String refreshOperationSha256() {
            return HexFormat.of().formatHex(refreshId().toByteArray());
        }

        SourceAuthorityMutationRequest requestRefresh(ReadRoute route, Instant deadline) {
            var operationId = refreshId();
            var command = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_MATERIALIZATION_REFRESH_VALUE,
                    operationId, refreshBody(), deadline);
            return SourceAuthorityChecks.original(route, operationId, command.intentSha256(), deadline)
                    .setMaterializationRefresh(command.envelope()).build();
        }

        @Override public ProviderActor provider() {
            if (operation instanceof Draft d) return d.actor();
            throw invalid("Materialization control has no object transfer");
        }

        /** Bind all transfer phases to the original reserved target. */
        public String statementSha256() {
            if (operation instanceof Seed || operation instanceof Refresh) {
                return HexFormat.of().formatHex(hash(ascii("PANGROVA-META-MATERIALIZATION-SEED-V17\0"), seedBody()));
            }
            Action action = operation instanceof Change control ? control : new Reserve();
            return HexFormat.of().formatHex(hash(ascii("PANGROVA-META-MATERIALIZATION-DDL-V17\0"), body(this, action)));
        }
    }

    private static byte[] uuid(UUID value) {
        return ByteBuffer.allocate(ID_BYTES).putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array();
    }

    private static void writeIdentity(java.io.DataOutputStream out, Intent intent) throws java.io.IOException {
        SourceCatalogIntentCodec.writeOwner(out, intent.owner());
        out.write(digestBytes(intent.acceptanceSha256()));
        var scope = intent.scope();
        out.writeLong(scope.authorizationRevision());
        text(out, scope.tenant(), MAX_TEXT);
        text(out, scope.principal(), MAX_TEXT);
        text(out, scope.tenant(), MAX_TEXT);
        text(out, intent.name().catalog(), MAX_IDENTIFIER);
        text(out, intent.name().schema(), MAX_IDENTIFIER);
        text(out, intent.name().table(), MAX_IDENTIFIER);
        text(out, intent.catalogIncarnation(), MAX_IDENTIFIER);
        out.writeLong(intent.catalogRevision());
        out.write(uuid(intent.incarnation()));
        out.writeBoolean(intent.dynamicTable());
        boolean typed=intent.sources().stream().anyMatch(Source::logical);
        out.writeShort(intent.sources().size()|(typed?0x8000:0));
        for (var source : intent.sources()) {
            if(typed)out.writeByte(source.logical()?2:1);
            text(out,scope.tenant(),MAX_IDENTIFIER);
            if(source.logical()){
                text(out,source.name().catalog(),MAX_IDENTIFIER);
                text(out,source.name().schema(),MAX_IDENTIFIER);
                text(out,source.name().table(),MAX_IDENTIFIER);
                text(out,source.catalogIncarnation(),MAX_IDENTIFIER);
                out.write(uuid(source.logicalIncarnation()));
            } else {
                text(out,source.name().catalog(),MAX_IDENTIFIER);
                text(out,source.catalogIncarnation(),MAX_IDENTIFIER);
                text(out,source.name().schema(),MAX_IDENTIFIER);
                text(out,source.name().table(),MAX_IDENTIFIER);
                out.write(uuid(source.tableUuid()));
            }
        }
        out.writeLong(intent.epoch());
        if (intent.initialLagMillis().isPresent()) {
            out.writeByte(0x7f);
            out.writeLong(intent.initialLagMillis().getAsLong());
        }
    }

    private static byte[] body(Intent intent, Action action) {
        if (intent.operation() instanceof Refresh || intent.operation() instanceof Seed) throw invalid(INVALID);
        if (intent.operation() instanceof Change c ? !action.equals(c) : !(action instanceof Phase)) {
            throw invalid("Mismatched materialization operation");
        }
        return SourceCatalogIntentCodec.encode(out -> {
            out.writeByte(action.tag());
            writeIdentity(out, intent);
            if (intent.operation() instanceof SetTargetLag lag) {
                out.writeLong(lag.millis());
            } else if (intent.operation() instanceof Draft draft) {
                var target = new ObjectTarget(draft.target(), draft.digest());
                out.write(ImmutableRootRefCodec.encodeTarget(target, MAX_BYTES));
                out.write(digestBytes(draft.actor().certificate()));
                out.writeLong(draft.actor().enrollmentRevision());
                if (action instanceof Transferred proof) {
                    var original = new ObjectRef(proof.original(), draft.digest());
                    target.requireMatches(original, MAX_BYTES);
                    out.write(digestBytes(proof.startSha256()));
                    ImmutableRootRefCodec.writeObject(out, original);
                }
            }
        });
    }

    @Override
    SourceAuthorityMutationRequest encode(ReadRoute route, Intent intent, Action action, Instant deadline) {
        var id = ByteString.copyFrom(hash(ascii("PANGROVA-META-MATERIALIZATION-OP-V17\0"),
                SourceCatalogIntentCodec.encode(out -> {
                    text(out, intent.owner().anchor().executionId(), 128);
                    out.writeByte(action.tag());
                })));
        var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_MATERIALIZATION_VALUE,
                id, body(intent, action), deadline);
        return SourceAuthorityChecks.original(route, id, command.intentSha256(), deadline)
                .setMaterialization(command.envelope()).build();
    }

    @Override
    SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent, Action action,
                                          SourceAuthorityMutationReceipt receipt) {
        return requireOutcome(request, intent, action, receipt);
    }

    static SourceAuthorityMutationReceipt requireOutcome(SourceAuthorityMutationRequest request, Intent intent,
            Action action, SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var row = receipt.getMaterialization();
        var proof = ByteString.EMPTY;
        if (action instanceof Start) proof = request.getIntentSha256();
        if (action instanceof Transferred issued) proof = ByteString.copyFrom(digestBytes(issued.startSha256()));
        if (!receipt.hasMaterialization() || !row.hasEpoch() || row.getAction() != action.tag()
                || row.getEpoch() != intent.epoch()
                || !row.getIncarnation().equals(ByteString.copyFrom(uuid(intent.incarnation())))
                || !proof.equals(row.getStartSha256())) throw invalid(INVALID);
        return receipt;
    }

}
