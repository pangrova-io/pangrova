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
        SUSPEND(6), RESUME(7), DROP(8), DROP_CASCADE(10);
        private final int tag;

        Control(int tag) { this.tag = tag; }
        @Override public int tag() { return tag; }
    }

    /** Original independently SDK-selected interval; no FULL request carries this field. */
    public record Interval(org.pangrova.connector.api.enums.ChangeSetMode mode,UUID baseGeneration,
            String beforeRetainedUseSha256,long beforeSnapshot,long targetSnapshot,String exactSdkIntervalSha256,String preparationSha256,
            org.pangrova.protocol.catalog.MaterializationGroupedMembership grouped){
        public Interval {
            if(!isIntervalMode(mode)
                    ||baseGeneration.equals(new UUID(0,0))||beforeSnapshot<=0||targetSnapshot<=0||beforeSnapshot==targetSnapshot)throw invalid(INVALID);
            digestBytes(beforeRetainedUseSha256);digestBytes(exactSdkIntervalSha256);digestBytes(preparationSha256);
            // Grouped kinds carry exactly one exact membership section; append
            // and partition replacement keep their original durable bytes.
            if((grouped!=null)!=org.pangrova.protocol.catalog.MaterializationGroupedMembership.grouped(mode))throw invalid(INVALID);
        }
        /** Append/partition intervals never carry grouped membership. */
        public Interval(org.pangrova.connector.api.enums.ChangeSetMode mode,UUID baseGeneration,
                String beforeRetainedUseSha256,long beforeSnapshot,long targetSnapshot,String exactSdkIntervalSha256,String preparationSha256){
            this(mode,baseGeneration,beforeRetainedUseSha256,beforeSnapshot,targetSnapshot,exactSdkIntervalSha256,preparationSha256,null);
        }
    }

    /** Exact original interval tag shared with Meta's IntervalKind and Worker approval. */
    static int intervalModeTag(org.pangrova.connector.api.enums.ChangeSetMode mode){
        if(mode==null)throw new IllegalArgumentException("Missing materialization interval mode");
        return switch(mode){
            case APPEND_ONLY -> 1;
            case PARTITION_REPLACE -> 2;
            case AFFECTED_KEY -> 3;
            case CDC -> 4;
        };
    }

    static boolean isIntervalMode(org.pangrova.connector.api.enums.ChangeSetMode mode){
        return mode==org.pangrova.connector.api.enums.ChangeSetMode.APPEND_ONLY
                ||mode==org.pangrova.connector.api.enums.ChangeSetMode.PARTITION_REPLACE
                ||mode==org.pangrova.connector.api.enums.ChangeSetMode.AFFECTED_KEY
                ||mode==org.pangrova.connector.api.enums.ChangeSetMode.CDC;
    }

    public record DependencySeedBinding(String readerIntentSha256,String originalSubjectSha256){
        public DependencySeedBinding{digestBytes(readerIntentSha256);digestBytes(originalSubjectSha256);}
        public static DependencySeedBinding original(MaterializationReaderClient.Request reader){
            return new DependencySeedBinding(HexFormat.of().formatHex(reader.digest()),reader.dependency().orElseThrow().originalSubjectSha256());
        }
    }

    /** The new immutable definition is a private candidate until the same ALTER publishes a real FULL generation. */
    public record ModeChange(String previousDefinitionSha256,long previousDefinitionRevision,UUID baseGeneration,
            Optional<String> originalStatementSha256,boolean definitionReplacement){
        public ModeChange{
            digestBytes(previousDefinitionSha256);Objects.requireNonNull(originalStatementSha256);
            originalStatementSha256.ifPresent(SourceCatalogIntentCodec::digestBytes);
            if(previousDefinitionRevision<=0||baseGeneration.equals(new UUID(0,0)))throw invalid(INVALID);
        }
        public ModeChange(String previousDefinitionSha256,long previousDefinitionRevision,UUID baseGeneration,
                Optional<String> originalStatementSha256){
            this(previousDefinitionSha256,previousDefinitionRevision,baseGeneration,originalStatementSha256,false);
        }
        public ModeChange bind(String original){if(originalStatementSha256.isPresent())throw invalid(INVALID);
            return new ModeChange(previousDefinitionSha256,previousDefinitionRevision,baseGeneration,Optional.of(original),definitionReplacement);}
        void fence(java.io.DataOutputStream out)throws java.io.IOException{
            out.write(digestBytes(previousDefinitionSha256));out.writeLong(previousDefinitionRevision);out.write(uuid(baseGeneration));
        }
    }

    /** No BEFORE snapshot exists after an empty original declaration. Bind the first
     * positive snapshot calculation to the retained source of its published generation. */
    public record FirstSnapshot(org.pangrova.connector.api.enums.ChangeSetMode mode, UUID baseGeneration,
            String beforeRetainedUseSha256, long targetSnapshot, String targetHeadSha256) {
        public FirstSnapshot {
            if ((mode != org.pangrova.connector.api.enums.ChangeSetMode.APPEND_ONLY
                    && mode != org.pangrova.connector.api.enums.ChangeSetMode.AFFECTED_KEY
                    && mode != org.pangrova.connector.api.enums.ChangeSetMode.CDC)
                    || baseGeneration == null || baseGeneration.equals(new UUID(0, 0)) || targetSnapshot <= 0) {
                throw invalid(INVALID);
            }
            digestBytes(beforeRetainedUseSha256);
            digestBytes(targetHeadSha256);
        }

        void write(java.io.DataOutputStream out) throws java.io.IOException {
            out.writeByte(0x74);
            out.writeByte(intervalModeTag(mode));
            out.write(uuid(baseGeneration));
            out.write(digestBytes(beforeRetainedUseSha256));
            out.writeLong(targetSnapshot);
            out.write(digestBytes(targetHeadSha256));
        }
    }

    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, Scope scope,
                         Name name, String catalogIncarnation, long catalogRevision, UUID incarnation,
                         boolean dynamicTable, List<Source> sources, long epoch, Operation operation,
                         OptionalLong initialLagMillis, Optional<String> bootstrapCreateSha256,Optional<Interval> interval,Optional<DependencySeedBinding> dependency,
                         Optional<ModeChange> modeChange, Optional<FirstSnapshot> firstSnapshot)
            implements Original {
        public Intent {
            digestBytes(acceptanceSha256);
            Objects.requireNonNull(scope);
            sources = List.copyOf(sources);
            Objects.requireNonNull(operation);
            Objects.requireNonNull(initialLagMillis);
            Objects.requireNonNull(bootstrapCreateSha256);
            Objects.requireNonNull(interval);Objects.requireNonNull(dependency);Objects.requireNonNull(modeChange);
            if (Objects.requireNonNull(firstSnapshot).isPresent()) {
                var heads = operation instanceof Seed seed ? seed.sourceHeads()
                        : operation instanceof Refresh refresh ? refresh.sourceHeads() : List.<Long>of();
                if (epoch < 2 || sources.size() != 1 || sources.get(0).logical() || !heads.equals(List.of(2L))
                        || initialLagMillis.isPresent() || bootstrapCreateSha256.isPresent()
                        || modeChange.isPresent() || interval.isPresent() || dependency.isPresent()) throw invalid(INVALID);
            }
            if(modeChange.isPresent()){
                var mode=modeChange.orElseThrow();
                if(epoch<2||sources.size()!=1||sources.get(0).logical()||mode.definitionReplacement()&&dynamicTable
                        ||initialLagMillis.isPresent()||bootstrapCreateSha256.isPresent()
                        ||interval.isPresent()||dependency.isPresent()||mode.originalStatementSha256().isPresent()!=(operation instanceof Seed||operation instanceof Refresh)
                        ||!(operation instanceof Draft||operation instanceof Seed||operation instanceof Refresh))throw invalid(INVALID);
            }
            if(operation instanceof Seed||operation instanceof Refresh){
                if(sources.stream().anyMatch(Source::logical)!=dependency.isPresent()||dependency.isPresent()&&(sources.size()!=1||interval.isPresent()
                        ||bootstrapCreateSha256.isPresent()&&!bootstrapCreateSha256.equals(Optional.of(dependency.orElseThrow().originalSubjectSha256()))))throw invalid(INVALID);
            }else if(dependency.isPresent())throw invalid(INVALID);
            if(interval.isPresent()&&(epoch<2||bootstrapCreateSha256.isPresent()||sources.size()!=1||sources.get(0).logical()
                    ||!(operation instanceof Seed||operation instanceof Refresh)))throw invalid(INVALID);
            if(interval.isPresent()&&interval.orElseThrow().grouped()!=null){
                var exact=interval.orElseThrow();var source=sources.get(0);
                try{
                    exact.grouped().requireDigest(exact.mode(),exact.baseGeneration(),exact.beforeSnapshot(),exact.targetSnapshot(),
                            scope.tenant(),source.name().catalog(),source.name().schema(),source.name().table(),source.tableUuid());
                }catch(IllegalArgumentException foreign){throw invalid(INVALID);}
            }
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
                Name name, String catalogIncarnation, long catalogRevision, UUID incarnation, boolean dynamicTable,
                List<Source> sources, long epoch, Operation operation, OptionalLong initialLagMillis,
                Optional<String> bootstrapCreateSha256, Optional<Interval> interval, Optional<DependencySeedBinding> dependency,
                Optional<ModeChange> modeChange) {
            this(owner, acceptanceSha256, scope, name, catalogIncarnation, catalogRevision, incarnation, dynamicTable,
                    sources, epoch, operation, initialLagMillis, bootstrapCreateSha256, interval, dependency, modeChange, Optional.empty());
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

        public Intent(SourceCatalogIntentCodec.DdlOwner owner,String acceptanceSha256,Scope scope,Name name,
                String catalogIncarnation,long catalogRevision,UUID incarnation,boolean dynamicTable,List<Source> sources,long epoch,
                Operation operation,OptionalLong initialLagMillis,Optional<String> bootstrapCreateSha256){
            this(owner,acceptanceSha256,scope,name,catalogIncarnation,catalogRevision,incarnation,dynamicTable,sources,epoch,operation,
                    initialLagMillis,bootstrapCreateSha256,Optional.empty(),Optional.empty());
        }

        public Intent(SourceCatalogIntentCodec.DdlOwner owner,String acceptanceSha256,Scope scope,Name name,String catalogIncarnation,
                long catalogRevision,UUID incarnation,boolean dynamicTable,List<Source> sources,long epoch,Operation operation,
                OptionalLong initialLagMillis,Optional<String> bootstrapCreateSha256,Optional<Interval> interval,Optional<DependencySeedBinding> dependency){
            this(owner,acceptanceSha256,scope,name,catalogIncarnation,catalogRevision,incarnation,dynamicTable,sources,epoch,
                    operation,initialLagMillis,bootstrapCreateSha256,interval,dependency,Optional.empty());
        }

        public Intent(SourceCatalogIntentCodec.DdlOwner owner,String acceptanceSha256,Scope scope,Name name,String catalogIncarnation,
                long catalogRevision,UUID incarnation,boolean dynamicTable,List<Source> sources,long epoch,Operation operation,
                OptionalLong initialLagMillis,Optional<String> bootstrapCreateSha256,Optional<Interval> interval){
            this(owner,acceptanceSha256,scope,name,catalogIncarnation,catalogRevision,incarnation,dynamicTable,sources,epoch,operation,
                    initialLagMillis,bootstrapCreateSha256,interval,Optional.empty());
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
                    OptionalLong.empty(), bootstrapCreateSha256,interval,dependency,modeChange,firstSnapshot);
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
                writeBootstrap(out);writeInterval(out);writeDependency(out);writeModeChange(out);
                if (firstSnapshot.isPresent()) firstSnapshot.orElseThrow().write(out);
            });
        }

        private byte[] refreshBody() {
            if (!(operation instanceof Refresh refresh)) throw invalid(INVALID);
            return SourceCatalogIntentCodec.encode(out -> {
                writeBase(out, refresh.seed());
                refresh.metadata().encodeTo(out);
                writeBootstrap(out);writeInterval(out);writeDependency(out);writeModeChange(out);
                if (firstSnapshot.isPresent()) firstSnapshot.orElseThrow().write(out);
            });
        }

        private void writeBootstrap(java.io.DataOutputStream out) throws java.io.IOException {
            if (bootstrapCreateSha256.isPresent()) {
                out.writeByte(0x7e);
                out.write(digestBytes(bootstrapCreateSha256.orElseThrow()));
            }
        }

        private void writeInterval(java.io.DataOutputStream out)throws java.io.IOException{
            if(interval.isEmpty())return;
            var exact=interval.orElseThrow();out.writeByte(0x7b);
            out.writeByte(intervalModeTag(exact.mode()));
            out.write(uuid(exact.baseGeneration()));out.write(digestBytes(exact.beforeRetainedUseSha256()));
            out.writeLong(exact.beforeSnapshot());out.writeLong(exact.targetSnapshot());out.write(digestBytes(exact.exactSdkIntervalSha256()));
            out.write(digestBytes(exact.preparationSha256()));
            if(exact.grouped()!=null)exact.grouped().write(out);
        }

        private void writeDependency(java.io.DataOutputStream out)throws java.io.IOException{
            if(dependency.isPresent()){var binding=dependency.orElseThrow();out.writeByte(0x77);
                out.write(digestBytes(binding.readerIntentSha256()));out.write(digestBytes(binding.originalSubjectSha256()));}
        }

        private void writeModeChange(java.io.DataOutputStream out)throws java.io.IOException{
            if(modeChange.isPresent()){
                var mode=modeChange.orElseThrow();out.writeByte(mode.definitionReplacement()?0x75:0x76);mode.fence(out);
                out.write(digestBytes(mode.originalStatementSha256().orElseThrow()));
            }
        }

        /** The subject remains the original CREATE, while each seed has its own immutable operation hash. */
        public String subjectStatementSha256() {
            if(modeChange.isPresent()&&modeChange.orElseThrow().originalStatementSha256().isPresent())return modeChange.orElseThrow().originalStatementSha256().orElseThrow();
            return dependency.map(DependencySeedBinding::originalSubjectSha256)
                    .orElseGet(()->interval.map(Interval::preparationSha256).orElseGet(()->bootstrapCreateSha256.orElseGet(this::statementSha256)));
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
            return HexFormat.of().formatHex(hash(ascii(modeChange.isPresent()?(modeChange.orElseThrow().definitionReplacement()
                    ?"PANGROVA-META-MATERIALIZATION-DEFINITION-REPLACEMENT-V17\0":"PANGROVA-META-MATERIALIZATION-MODE-CHANGE-V17\0"):
                    "PANGROVA-META-MATERIALIZATION-DDL-V17\0"), body(this, action)));
        }
    }

    private static byte[] uuid(UUID value) {
        return ByteBuffer.allocate(ID_BYTES).putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array();
    }

    private static void writeIdentity(java.io.DataOutputStream out, Intent intent) throws java.io.IOException {
        writeIdentity(out,intent.owner(),intent.acceptanceSha256(),intent.scope(),intent.name(),intent.catalogIncarnation(),
                intent.catalogRevision(),intent.incarnation(),intent.dynamicTable(),intent.sources(),intent.epoch(),intent.initialLagMillis());
    }

    static void writeIdentity(java.io.DataOutputStream out, SourceCatalogIntentCodec.DdlOwner owner,String acceptance,
            Scope scope,Name name,String catalogIncarnation,long catalogRevision,UUID incarnation,
            boolean dynamic,List<Source> sources,long epoch,OptionalLong initialLag) throws java.io.IOException {
        SourceCatalogIntentCodec.writeOwner(out, owner);
        out.write(digestBytes(acceptance));
        out.writeLong(scope.authorizationRevision());
        text(out, scope.tenant(), MAX_TEXT);
        text(out, scope.principal(), MAX_TEXT);
        text(out, scope.tenant(), MAX_TEXT);
        text(out, name.catalog(), MAX_IDENTIFIER);
        text(out, name.schema(), MAX_IDENTIFIER);
        text(out, name.table(), MAX_IDENTIFIER);
        text(out, catalogIncarnation, MAX_IDENTIFIER);
        out.writeLong(catalogRevision);
        out.write(uuid(incarnation));
        out.writeBoolean(dynamic);
        boolean typed=sources.stream().anyMatch(Source::logical);
        out.writeShort(sources.size()|(typed?0x8000:0));
        for (var source : sources) {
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
        out.writeLong(epoch);
        if (initialLag.isPresent()) {
            out.writeByte(0x7f);
            out.writeLong(initialLag.getAsLong());
        }
    }

    private static byte[] body(Intent intent, Action action) {
        if (intent.operation() instanceof Refresh || intent.operation() instanceof Seed) throw invalid(INVALID);
        if (intent.operation() instanceof Change c ? !action.equals(c) : !(action instanceof Phase)) {
            throw invalid("Mismatched materialization operation");
        }
        return SourceCatalogIntentCodec.encode(out -> {
            if(intent.modeChange().isPresent()){
                var transition=intent.modeChange().orElseThrow();transition.fence(out);
                if(transition.definitionReplacement())out.writeByte(0x75);
            }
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
        boolean mode=intent.modeChange().isPresent();
        var id = ByteString.copyFrom(hash(ascii(mode?(intent.modeChange().orElseThrow().definitionReplacement()
                ?"PANGROVA-META-MATERIALIZATION-DEFINITION-REPLACEMENT-OP-V17\0":"PANGROVA-META-MATERIALIZATION-MODE-CHANGE-OP-V17\0"):
                "PANGROVA-META-MATERIALIZATION-OP-V17\0"),
                SourceCatalogIntentCodec.encode(out -> {
                    text(out, intent.owner().anchor().executionId(), 128);
                    out.writeByte(action.tag());
                })));
        var command = SourcePublicationIntentCodec.command(mode?SourceIntentKind.SOURCE_INTENT_KIND_MATERIALIZATION_MODE_CHANGE_VALUE:
                SourceIntentKind.SOURCE_INTENT_KIND_MATERIALIZATION_VALUE,id,body(intent,action),deadline);
        var request=SourceAuthorityChecks.original(route,id,command.intentSha256(),deadline);
        return (mode?request.setMaterializationModeChange(command.envelope()):request.setMaterialization(command.envelope())).build();
    }

    @Override SourceAuthorityEntered.Kind entryKind(Intent intent){
        return intent.modeChange().isPresent()?SourceAuthorityEntered.Kind.MATERIALIZATION_MODE_CHANGE:SourceAuthorityEntered.Kind.MATERIALIZATION;
    }

    @Override
    SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent, Action action,
                                          SourceAuthorityMutationReceipt receipt) {
        return requireOutcome(request, intent, action, receipt);
    }

    static SourceAuthorityMutationReceipt requireOutcome(SourceAuthorityMutationRequest request, Intent intent,
            Action action, SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        boolean mode=intent.modeChange().isPresent()&&intent.operation() instanceof Draft;
        var row=mode?receipt.getMaterializationModeChange():receipt.getMaterialization();
        var proof = ByteString.EMPTY;
        if (action instanceof Start) proof = request.getIntentSha256();
        if (action instanceof Transferred issued) proof = ByteString.copyFrom(digestBytes(issued.startSha256()));
        if (!(mode?receipt.hasMaterializationModeChange():receipt.hasMaterialization()) || !row.hasEpoch() || row.getAction() != action.tag()
                || row.getEpoch() != intent.epoch()
                || !row.getIncarnation().equals(ByteString.copyFrom(uuid(intent.incarnation())))
                || !proof.equals(row.getStartSha256())) throw invalid(INVALID);
        return receipt;
    }

}
