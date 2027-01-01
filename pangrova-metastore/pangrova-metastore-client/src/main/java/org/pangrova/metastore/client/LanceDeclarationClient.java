package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceDeclarationFormat.NameBinding;
import org.pangrova.protocol.meta.v1.LanceClosedDataFile;
import org.pangrova.protocol.meta.v1.LanceDeclarationObservation;
import org.pangrova.metastore.client.StageImportAuthorityClient.Destination;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadLanceBlobAcceptanceRequest;
import org.pangrova.protocol.meta.v1.ReadLanceBlobAcceptanceResponse;
import org.pangrova.protocol.meta.v1.ReadLanceDeclarationRequest;
import org.pangrova.protocol.meta.v1.ReadLanceDeclarationResponse;
import org.pangrova.protocol.meta.v1.ReadLanceMaintenanceSourceRequest;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Read the original format bytes only under the current INSERT authority for one physical table. */
@Internal
public final class LanceDeclarationClient {
    private static final int MAX_FRAME = 96 * 1024;
    private static final int MAX_MAINTENANCE_FRAME = 4 * 1024 * 1024;
    private static final int MAX_MEMBERS = 256;
    private static final int MAX_BTREE_MEMBERS = 8;
    private static final long MAX_DATA_BYTES = 64L * 1024 * 1024;
    private static final int MAX_DOCUMENT = 48 * 1024;
    private static final String ERROR = "Invalid Lance declaration";
    private static final int MAX_NAME = 3 * 255;
    private static final int MAX_PRINCIPAL = 3 * 512;
    private static final int MAX_EXECUTION = 128;
    private static final byte[] STATEMENT = ascii("PANGROVA-META-ORIGINAL-LANCE-CREATE-DDL-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-ORIGINAL-LANCE-CREATE-OP-V17\0");
    private static final byte[] PHYSICAL = ascii("PANGROVA-META-LANCE-PHYSICAL-ID-V17\0");
    private static final byte[] NAME_BINDING = ascii("PANGROVA-LANCE-NAME-BINDING-V17\0");
    private static final long VERSION_MASK = 0xf000L;
    private static final long VERSION_EIGHT = 0x8000L;
    private static final long VARIANT_PAYLOAD = 0x3fff_ffff_ffff_ffffL;
    private final Channel channel;
    private final ReadRoute route;

    LanceDeclarationClient(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    /** Select the same fresh physical root on every reconstruction of this exact DDL. */
    public static String physicalId(String execution, String acceptanceSha256) {
        var id = ByteBuffer.wrap(hash(PHYSICAL, encode(out -> {
            text(out, execution, MAX_EXECUTION);
            out.write(digestBytes(acceptanceSha256));
        })));
        return new UUID(id.getLong() & ~VERSION_MASK | VERSION_EIGHT,
                id.getLong() & VARIANT_PAYLOAD | Long.MIN_VALUE).toString();
    }

    /** Exact declaration produced by the format and fingerprinted by the native schema owner. */
    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, String actor,
                         long authorizationRevision, long namespaceGeneration,
                         SourcePublicationIntentCodec.SourceIdentity source,
                         ByteString schema, ByteString document) {
        public Intent {
            if (namespaceGeneration < 0 || document.isEmpty() || document.size() > MAX_DOCUMENT || authorizationRevision <= 0
                    || !source.tableId().equals(physicalId(owner.anchor().executionId(), acceptanceSha256))
                    || source.generation() != 1 || !source.datasetUri().endsWith("/" + source.tableId() + ".lance")) {
                throw invalid(ERROR);
            }
            SourceAuthorityChecks.copyDigest(schema.toByteArray(), "Lance physical schema");
        }

        private byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptanceSha256));
                text(out, source.tenant(), MAX_NAME);
                text(out, actor, MAX_PRINCIPAL);
                out.writeLong(authorizationRevision);
                out.writeLong(namespaceGeneration);
                SourcePublicationIntentCodec.writeSourceIdentity(out, source);
                out.write(schema.toByteArray());
                out.write(Sha256Digests.sha256().digest(document.toByteArray()));
                SourceCatalogIntentCodec.frame(out, document.toByteArray());
            });
        }

        public String statementSha256() {
            return HexFormat.of().formatHex(hash(STATEMENT, body()));
        }

        SourceAuthorityMutationRequest request(ReadRoute route, Instant deadline) {
            var operation = ByteString.copyFrom(hash(OPERATION, encode(out -> text(out, owner.anchor().executionId(),
                    MAX_EXECUTION))));
            var command = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_LANCE_DECLARATION_VALUE, operation, body(), deadline);
            return SourceAuthorityChecks.original(route, operation, command.intentSha256(), deadline)
                    .setLanceDeclaration(command.envelope()).build();
        }
    }

    /** Resolve a lost response with the original command, never a second CREATE. */
    public long create(Intent intent, Instant deadline, MetaCallDeadline workflow) {
        var request = intent.request(route, deadline);
        var receipt = SourceMutation.submit(channel, request, deadline, workflow, MAX_FRAME);
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!request.getOperationId().equals(receipt.getLanceDeclarationSha256())) throw invalid(ERROR);
        return receipt.getAppliedRevision();
    }

    /** A submitted signature is not authority: the server requires the actual live ROOT administrator and original operator. */
    public long installProtected(LanceProtectedRead.Signed policy, Instant deadline, MetaCallDeadline workflow) {
        if (!route.equals(policy.policy().route())) throw invalid(ERROR);
        var body=policy.canonical();var operation=ByteString.copyFrom(Sha256Digests.sha256().digest(body));
        var command=SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_LANCE_PROTECTED_READ_VALUE,
                operation,body,deadline);
        var request=SourceAuthorityChecks.original(route,operation,command.intentSha256(),deadline)
                .setLanceProtectedRead(command.envelope()).build();
        var receipt=SourceMutation.submit(channel,request,deadline,workflow,MAX_FRAME);
        SourceAuthorityChecks.requireReceipt(request,receipt);
        if(!receipt.getLanceProtectedReadSha256().equals(operation))throw invalid(ERROR);
        return receipt.getAppliedRevision();
    }

    /** One authoritative mode decision. Never turn an unavailable policy or missing head into unrestricted access. */
    /** A distinct source mutation binds this borrowed quality child to its original native version. */
    /** Resolve schema discovery against the original SQL and its independently qualified observer. */
    public LanceOfficialBtreeIssuance issueOriginalOssBtreeSchema(LanceOfficialBtreeClaim.Receipt qualification,
            org.pangrova.protocol.v2.DatasetScanPartitionsRequest scan, Instant deadline, MetaCallDeadline workflow) {
        return LanceOfficialBtreeIssuance.schema(channel, route, qualification, scan, deadline, workflow);
    }

    /** Acquire the original immutable qualification only; no Native or provider side effect. */
    public LanceOfficialBtreeClaim.Receipt qualifyOriginalOssBtree(LanceOfficialBtreeClaim.Request original,
            Instant deadline, MetaCallDeadline workflow) {
        return LanceOfficialBtreeClaim.acquire(channel,route,original,deadline,workflow);
    }

    public LanceQualityReaderClient.Pin acquireQuality(LanceQualityReaderClient.Request original,
            Instant deadline, MetaCallDeadline workflow) {
        return new LanceQualityReaderClient(channel, route).acquire(original, deadline, workflow);
    }

    public LanceQualityReaderClient.Pin acquireQuality(SourceCoordinatorActor actor, LanceQualityReaderClient.Seed seed,
            Instant deadline, MetaCallDeadline workflow) {
        var name=new Name(seed.tenant(),seed.principal(),seed.authorizationRevision(),seed.catalog(),seed.incarnation(),
                seed.catalogRevision(),seed.schema(),seed.table());
        var query=request(actor,name,deadline).setQualitySelection(seed.selector()).build();
        var original=read(query,deadline,workflow);
        if (!original.uuid().equals(seed.uuid()) || original.version()<=0 || original.blobParent().isPresent() == original.parent().isPresent())
            throw invalid("Original Lance quality preflight did not return the rule's native publication");
        original.qualityRoot();
        var physical=new SourcePublicationIntentCodec.SourceIdentity(seed.tenant(),seed.catalog(),seed.schema(),seed.table(),
                original.physicalId(),original.uri(),seed.incarnation(),original.generation(),seed.catalogRevision(),original.storageScope());
        return acquireQuality(seed.bind(physical,original.version()),deadline,workflow);
    }

    public ReadLanceDeclarationRequest qualityPreplanRequest(SourceCoordinatorActor actor,LanceQualityReaderClient.Pin pin,
            UUID tableUuid,Instant deadline) {
        var i=pin.request();var src=i.source();
        var name=new Name(src.tenant(),i.principal(),i.authorizationRevision(),src.catalog(),src.deploymentIncarnation(),
                src.deploymentRevision(),src.schema(),src.table());
        return request(actor,name,deadline).setTableUuid(id(tableUuid)).setPhysicalId(src.tableId())
                .setDatasetUri(src.datasetUri()).setQualitySelection(pin.selector()).build();
    }

    Observed qualityObservation(ReadLanceDeclarationRequest request,Instant deadline,MetaCallDeadline workflow) {
        if(!request.hasQualitySelection() || !request.getQualitySelection().getOriginalPreflight().isEmpty()
                || request.getQualitySelection().getPinSha256().size()!=32)throw invalid(ERROR);
        return read(request,deadline,workflow);
    }

    public Observed qualityInput(SourceCoordinatorActor actor, LanceQualityReaderClient.Pin pin,
            UUID tableUuid, Instant deadline, MetaCallDeadline workflow) {
        var i = pin.request();
        var src = i.source();
        var name = new Name(src.tenant(), i.principal(), i.authorizationRevision(), src.catalog(),
                src.deploymentIncarnation(), src.deploymentRevision(), src.schema(), src.table());
        var request = request(actor,name,deadline).setTableUuid(id(tableUuid))
                .setPhysicalId(src.tableId()).setDatasetUri(src.datasetUri())
                .setQualitySelection(pin.selector()).build();
        var value = read(request,deadline,workflow);
        if (value.version()!=i.version() || value.generation()!=src.generation()
                || !value.uuid().equals(tableUuid) || !value.physicalId().equals(src.tableId())
                || !value.uri().equals(src.datasetUri()) || !value.storageScope().equals(src.exactStorageScopeSha256())
                || value.parent().isPresent() == value.blobParent().isPresent()) {
            throw invalid("Original Lance quality root changed");
        }
        value.qualityRoot();
        return value;
    }

    /** The declaration, ordinary SQL pin and aggregate DATA seal share one authorized read cut. */
    public record PartitionClosure(LanceScalarRead.Ordinary original, long members, String digest) {
        public PartitionClosure {
            if (original == null || original.version() <= 0 || original.rows() < 0
                    || original.btree().isPresent() || original.nameBinding().isPresent()
                    || !original.source().datasetUri().startsWith("s3://")
                    || members < 0 || members > MAX_MEMBERS || members == 0 && original.rows() != 0) {
                throw invalid(ERROR);
            }
            digestBytes(digest);
        }
    }

    public PartitionClosure partitionClosure(SourceCoordinatorActor actor, Name name, String query,
            String acceptance, long version, Instant deadline, MetaCallDeadline workflow) {
        var request = scalarRequest(actor, name, query, acceptance, version, deadline, true);
        var row = readScalar(request, deadline, workflow);
        if (!(scalarDecision(name, request, row) instanceof LanceScalarRead.Ordinary original)) {
            throw invalid(ERROR);
        }
        var closure = row.getOrdinaryScalarPlan().getPartitionClosure();
        return new PartitionClosure(original, closure.getMembers(), digest(closure.getMembershipSha256()));
    }

    public LanceScalarRead.Decision scalarPlanning(SourceCoordinatorActor actor, Name name, String queryId,
            String acceptance, long version, Instant deadline, MetaCallDeadline workflow) {
        var source = scalarRequest(actor, name, queryId, acceptance, version, deadline, false);
        return scalarObservation(name, source, deadline, workflow);
    }

    private ReadLanceDeclarationRequest scalarRequest(SourceCoordinatorActor actor, Name name, String queryId,
            String acceptance, long version, Instant deadline, boolean closure) {
        if (queryId == null || queryId.isBlank() || queryId.length() > MAX_EXECUTION
                || version < 0 || closure && version == 0) throw invalid(ERROR);
        return request(actor, name, deadline).setOrdinaryScalarSelection(
                org.pangrova.protocol.meta.v1.LanceScalarPlanSelection.newBuilder().setQueryId(queryId)
                        .setOriginalAcceptanceSha256(ByteString.copyFrom(digestBytes(acceptance)))
                        .setSourceVersion(version).setPartitionClosure(closure)).build();
    }

    public ReadLanceDeclarationRequest scalarPreplanRequest(SourceCoordinatorActor actor,Name name,String query,
            String accepted,LanceScalarRead.Ordinary selected,Instant deadline) {
        return request(actor,name,deadline).setTableUuid(id(selected.uuid())).setPhysicalId(selected.source().tableId())
                .setDatasetUri(selected.source().datasetUri()).setOrdinaryScalarSelection(org.pangrova.protocol.meta.v1.LanceScalarPlanSelection
                    .newBuilder().setQueryId(query).setOriginalAcceptanceSha256(ByteString.copyFrom(digestBytes(accepted)))
                    .setSourceVersion(selected.version())).build();
    }
    LanceScalarRead.Decision scalarObservation(Name name, ReadLanceDeclarationRequest source,
            Instant deadline, MetaCallDeadline workflow) {
        if (!source.hasOrdinaryScalarSelection() || source.getOrdinaryScalarSelection().getPartitionClosure()) {
            throw invalid(ERROR);
        }
        return scalarDecision(name, source, readScalar(source, deadline, workflow));
    }

    private LanceDeclarationObservation readScalar(ReadLanceDeclarationRequest source, Instant deadline,
            MetaCallDeadline workflow) {
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),ReadLanceDeclarationResponse.parser(),MAX_FRAME);
        workflow.limit(deadline);var result=MetaClient.unary(channel,method,source,MAX_FRAME,workflow);
        if(!result.hasObservation())throw invalid("No original Lance SQL planning decision");
        var row=result.getObservation();
        if(!row.getSelection().equals(source) || !row.hasOrdinaryScalarPlan() || row.hasProtectedPolicy()
                || row.hasOriginalSqlBlobRelease() || row.hasOriginalSqlBlobField()
                || row.hasOriginalBlobVersionAudit() || row.hasBlobCustodyCounts() || row.hasOriginalExtentReceiptFrame()
                || row.hasBlobHead() || row.hasMaintenance() || row.getDataFilesCount()>MAX_MEMBERS+MAX_BTREE_MEMBERS)throw invalid(ERROR);
        var observed=ReadObservationChecks.requireReadCut(route,row.getSelection().getRoute(),row.getApplied(),row.getObservedAt(),deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed,row.getObservationExpiresAt(),deadline,ERROR));
        var choice = row.getOrdinaryScalarPlan();
        boolean closure = source.getOrdinaryScalarSelection().getPartitionClosure();
        if (closure != choice.hasPartitionClosure() || !choice.getUnknownFields().asMap().isEmpty()
                || !row.getOriginalOssBtreeDataSha256().isEmpty() || !row.getOriginalQualityPinSha256().isEmpty()
                || row.hasCompactionMembers()) throw invalid(ERROR);
        if (closure && (!choice.hasOrdinaryPin() || row.hasNameBinding() || row.getDataFilesCount() != 0
                || !row.getDatasetUri().startsWith("s3://") || !row.getUnknownFields().asMap().isEmpty()
                || !row.getManifest().getUnknownFields().asMap().isEmpty()
                || !choice.getPartitionClosure().getUnknownFields().asMap().isEmpty())) throw invalid(ERROR);
        return row;
    }

    private static LanceScalarRead.Decision scalarDecision(Name name, ReadLanceDeclarationRequest source,
            LanceDeclarationObservation row) {
        var queryId = source.getOrdinaryScalarSelection().getQueryId();
        var version = source.getOrdinaryScalarSelection().getSourceVersion();
        var choice=row.getOrdinaryScalarPlan();
        if(choice.hasProtectedPolicyRequired()){
            var hidden=row.toBuilder().clearSelection().clearApplied().clearObservedAt().clearObservationExpiresAt().clearOrdinaryScalarPlan().build();
            if(!hidden.equals(LanceDeclarationObservation.getDefaultInstance()))throw invalid(ERROR);
            return new LanceScalarRead.ProtectedRequired(digest(choice.getProtectedPolicyRequired()));
        }
        boolean btree = row.getDatasetUri().startsWith("oss://");
        if (!btree && row.getDataFilesCount() != 0) throw invalid(ERROR);
        if(!choice.hasOrdinaryPin() || !row.hasManifest() || row.getHeadRevision()!=Math.addExact(row.getVersion(),1)
                || row.getVersion()<=0 || version>0 && version!=row.getVersion() || row.getRowCount()<0
                || row.getTableUuid().size()!=16 || row.getDeclaration().isEmpty() || row.getDeclaration().size()>MAX_DOCUMENT
                || !btree && !row.getDatasetUri().startsWith("s3://") || !row.getDatasetUri().endsWith("/"+row.getPhysicalId()+".lance")
                || !row.getDeclarationSha256().equals(ByteString.copyFrom(Sha256Digests.sha256().digest(row.getDeclaration().toByteArray()))))throw invalid(ERROR);
        var id=row.getTableUuid().asReadOnlyByteBuffer();var uuid=new UUID(id.getLong(),id.getLong());
        var physical=new SourcePublicationIntentCodec.SourceIdentity(name.tenant(),name.catalog(),name.schema(),name.table(),
                row.getPhysicalId(),row.getDatasetUri(),name.catalogIncarnation(),row.getGeneration(),name.catalogRevision(),digest(row.getExactStorageScopeSha256()));
        if(!uuid.equals(originalPhysicalUuid(name.tenant(),name.catalog(),name.catalogIncarnation(),physical.tableId(),physical.generation())))throw invalid(ERROR);
        String fingerprint=digest(row.getCommitFingerprint());var manifest=manifest(physical.datasetUri(),fingerprint,physical.exactStorageScopeSha256(),row.getManifest());
        Optional<LanceScalarRead.Btree> index = Optional.empty();
        if (btree) {
            var pin = choice.getOrdinaryPin().asReadOnlyByteBuffer();
            if (pin.remaining() < 48 || pin.getInt() != 0x4c425031) throw invalid(ERROR);
            var selected = new Observed(row.getGeneration(), row.getHeadRevision(), row.getVersion(), row.getRowCount(),
                    row.getSchemaSha256(), row.getDeclaration(), uuid, row.getPhysicalId(), row.getDatasetUri(),
                    physical.exactStorageScopeSha256(), digest(row.getHeadPayloadSha256()),
                    Optional.of(new Parent(fingerprint, manifest)));
            var members = exactMembers(selected, row);
            int field = pin.getInt(pin.limit() - 44);
            index = Optional.of(new LanceScalarRead.Btree(field, members));
        }
        var authorized = index;
        var nameBinding = nameBinding(row);
        var declaration = scalarDeclarationDigest(row, nameBinding);
        var raw=ByteString.copyFrom(encode(out->{
            out.writeInt(btree ? 0x4c425031 : 0x4c535031);SourcePublicationIntentCodec.writeSourceIdentity(out,physical);
            SourceCatalogIntentCodec.frame(out,queryId.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            SourceCatalogIntentCodec.frame(out,name.principal().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            for(long n:new long[]{name.authorizationRevision(),row.getVersion(),row.getHeadRevision(),row.getRowCount()})out.writeLong(n);
            for(var h:java.util.List.of(source.getOrdinaryScalarSelection().getOriginalAcceptanceSha256(),declaration,
                    row.getSchemaSha256(),row.getCommitFingerprint(),row.getHeadPayloadSha256()))out.write(digestBytes(digest(h)));
            out.writeByte(btree ? 2 : 1);out.write(digestBytes(physical.exactStorageScopeSha256()));
            SourceCatalogIntentCodec.frame(out,row.getManifest().getObjectKey().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            SourceCatalogIntentCodec.frame(out,row.getManifest().getVersionId().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            out.writeLong(manifest.revision().sizeBytes());out.write(digestBytes(manifest.sha256()));
            if (authorized.isPresent()) {
                var selected = authorized.orElseThrow();
                out.writeInt(selected.fieldId());
                out.writeInt(selected.members().data().size());
                out.writeInt(selected.members().indexes().size());
                out.write(digestBytes(selected.membershipSha256()));
            }
        }));
        if(raw.size()>8192 || !raw.equals(choice.getOrdinaryPin()))throw invalid(ERROR);
        return new LanceScalarRead.Ordinary(physical,uuid,row.getHeadRevision(),row.getVersion(),row.getRowCount(),fingerprint,
                digest(row.getSchemaSha256()),row.getDeclaration(),manifest,raw,index,nameBinding);
    }

    static Optional<NameBinding> nameBinding(LanceDeclarationObservation row) {
        if (!row.hasNameBinding()) return Optional.empty();
        var binding = row.getNameBinding();
        if (binding.getOriginalTable().isBlank() || binding.getCurrentTable().isBlank()
                || !binding.getCurrentTable().equals(row.getSelection().getTable())
                || !binding.getTableUuid().equals(row.getTableUuid()) || binding.getTableUuid().size() != 16
                || !binding.getDeclarationSha256().equals(row.getDeclarationSha256())
                || binding.getDeclarationSha256().size() != 32 || binding.getAppliedRevision() <= 0
                || Long.compareUnsigned(binding.getAppliedRevision(), row.getApplied().getIndex()) > 0
                || !binding.getUnknownFields().asMap().isEmpty()) throw invalid(ERROR);
        return Optional.of(new NameBinding(binding.getOriginalTable(), binding.getCurrentTable(),
                binding.getAppliedRevision(), digest(row.getHeadPayloadSha256())));
    }

    /** The pin must expire even when a subsequent rename restores the same spelling. */
    static ByteString scalarDeclarationDigest(LanceDeclarationObservation row,
            Optional<NameBinding> binding) {
        if (binding.isEmpty()) return row.getDeclarationSha256();
        return ByteString.copyFrom(hash(NAME_BINDING, encode(out -> {
            row.getDeclarationSha256().writeTo(out);
            text(out, row.getSelection().getTable(), MAX_NAME);
            out.writeLong(binding.orElseThrow().appliedRevision());
        })));
    }

    /** The original SQL-specific view. It cannot yield raw members, an object reader, unfiltered statistics or a Blob receipt. */
    public LanceProtectedRead.Selection protectedSelection(SourceCoordinatorActor actor, Name name, String originalQuery,
            String originalAcceptance, long version, Instant deadline, MetaCallDeadline workflow) {
        if(version<0 || originalQuery==null || originalQuery.isBlank() || originalQuery.length()>128)throw invalid(ERROR);
        var original=request(actor,name,deadline).setProtectedSelection(
                org.pangrova.protocol.meta.v1.LanceProtectedSelection.newBuilder().setQueryId(originalQuery)
                        .setOriginalAcceptanceSha256(ByteString.copyFrom(digestBytes(originalAcceptance))).setSourceVersion(version)).build();
        return protectedObservation(name,original,version,deadline,workflow);
    }

    /** One original physical selection for the metadata-only Worker role. */
    public ReadLanceDeclarationRequest protectedPreplanRequest(SourceCoordinatorActor actor, Name name,
            String query, String accepted,LanceProtectedRead.Selection selected,Instant deadline) {
        var source=selected.policy().policy().source();
        return request(actor,name,deadline).setTableUuid(id(selected.uuid())).setPhysicalId(source.tableId()).setDatasetUri(source.datasetUri())
                .setProtectedSelection(org.pangrova.protocol.meta.v1.LanceProtectedSelection.newBuilder().setQueryId(query)
                        .setOriginalAcceptanceSha256(ByteString.copyFrom(digestBytes(accepted))).setSourceVersion(selected.version())).build();
    }

    LanceProtectedRead.Selection protectedObservation(Name name,ReadLanceDeclarationRequest original,long version,
            Instant deadline,MetaCallDeadline workflow) {
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),ReadLanceDeclarationResponse.parser(),MAX_FRAME);
        workflow.limit(deadline);var response=MetaClient.unary(channel,method,original,MAX_FRAME,workflow);
        if(response.hasUnavailable())throw new IllegalStateException("Protected Lance selection refused "+SourceAuthorityChecks.requireReason(response.getUnavailable()));
        var row=response.getObservation();
        if(!response.hasObservation() || !row.getSelection().equals(original) || row.hasNameBinding()
                || row.hasOrdinaryScalarPlan() || row.hasOriginalSqlBlobRelease() || row.hasOriginalSqlBlobField() || row.hasOriginalBlobVersionAudit() || !row.hasProtectedPolicy()
                || row.getVersion()<=0 || version!=0 && row.getVersion()!=version || row.getHeadRevision()<=0 || row.getRowCount()!=0 || row.hasBlobHead() || !row.hasManifest()
                || row.getDataFilesCount()!=0 || row.hasMaintenance() || !row.getCommitFingerprint().isEmpty() || !row.getHeadPayloadSha256().isEmpty()
                || row.getTableUuid().size()!=16 || row.getDeclaration().isEmpty() || row.getDeclaration().size()>MAX_DOCUMENT)throw invalid(ERROR);
        var observed=ReadObservationChecks.requireReadCut(route,row.getSelection().getRoute(),row.getApplied(),row.getObservedAt(),deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed,row.getObservationExpiresAt(),deadline,ERROR));
        var id=row.getTableUuid().asReadOnlyByteBuffer();
        var selected=LanceProtectedRead.selection(row.getProtectedPolicy(),new UUID(id.getLong(),id.getLong()),row.getVersion(),row.getHeadRevision(),row.getDeclaration(),
                fingerprint->manifest(row.getDatasetUri(),fingerprint,digest(row.getExactStorageScopeSha256()),row.getManifest()));
        var spec=selected.policy().policy();var source=spec.source();
        if(!spec.route().equals(route) || !source.tenant().equals(name.tenant()) || !source.catalog().equals(name.catalog())
                || !source.schema().equals(name.schema()) || !source.table().equals(name.table()) || !source.deploymentIncarnation().equals(name.catalogIncarnation())
                || source.deploymentRevision()!=name.catalogRevision() || source.generation()!=row.getGeneration()
                || !source.tableId().equals(row.getPhysicalId()) || !source.datasetUri().equals(row.getDatasetUri())
                || !source.exactStorageScopeSha256().equals(digest(row.getExactStorageScopeSha256()))
                || !spec.schemaSha256().equals(digest(row.getSchemaSha256())) || !spec.declarationSha256().equals(digest(row.getDeclarationSha256()))
                || spec.expectedAuthorizationRevision()>=name.authorizationRevision())throw invalid(ERROR);
        return selected;
    }

    public record Name(String tenant, String principal, long authorizationRevision, String catalog,
                       String catalogIncarnation, long catalogRevision, String schema, String table) {}

    /** The original declaration and the current head are observed in the same read view. */
    public record Observed(long generation, long revision, long version, long rows, ByteString schema,
                           ByteString document, UUID uuid, String physicalId, String uri, String storageScope,
                           String payloadSha256, Optional<Parent> parent, Optional<BlobParent> blobParent,
                           Optional<NameBinding> nameBinding) {
        public Observed(long generation, long revision, long version, long rows, ByteString schema,
                ByteString document, UUID uuid, String physicalId, String uri, String storageScope,
                String payloadSha256, Optional<Parent> parent, Optional<BlobParent> blobParent) {
            this(generation, revision, version, rows, schema, document, uuid, physicalId, uri, storageScope,
                    payloadSha256, parent, blobParent, Optional.empty());
        }
        public Observed(long generation,long revision,long version,long rows,ByteString schema,ByteString document,
                UUID uuid,String physicalId,String uri,String storageScope,String payloadSha256,Optional<Parent> parent) {
            this(generation,revision,version,rows,schema,document,uuid,physicalId,uri,storageScope,payloadSha256,parent,Optional.empty());
        }
        /** Only the original manifest is shared. A Blob root never supplies an ordinary transaction. */
        public QualityRoot qualityRoot() {
            if (version <= 0 || revision != version + 1 || !uri.startsWith("s3://")
                    || parent.isPresent() == blobParent.isPresent()) throw invalid(ERROR);
            if (blobParent.isPresent()) {
                var blob = blobParent.orElseThrow();
                if (version > 64 || rows <= 0) throw invalid(ERROR);
                return new QualityRoot(blob.fingerprint(), blob.manifest(), true);
            }
            var ordinary = parent.orElseThrow();
            return new QualityRoot(ordinary.fingerprint(), ordinary.manifest(), false);
        }
        public Observed {
            if (blobParent.isPresent() && (version<=0 || parent.isPresent() || !payloadSha256.isEmpty())) throw invalid(ERROR);
        }
    }

    /** An actual SQL-committed P2 native parent, not an ordinary source or an object-read grant. */
    public record BlobParent(String execution,String fingerprint,ExactReceipt manifest,RetentionOrigin origin,
            String extentRoot,String rowRoot,long members,long dataBytes,int field,String semanticSchema,String nativeMetadata) {}


    public record QualityRoot(String fingerprint, ExactReceipt manifest, boolean blob) {}
    public record Parent(String fingerprint, ExactReceipt manifest) {}

    private static String digest(ByteString value) {
        SourceAuthorityChecks.digest(value);
        return HexFormat.of().formatHex(value.toByteArray());
    }

    private static Optional<Parent> parent(LanceDeclarationObservation row, String scope) {
        if (row.getVersion() == 0) {
            if (row.hasManifest() || !row.getCommitFingerprint().isEmpty()
                    || !row.getDeclarationSha256().equals(row.getHeadPayloadSha256())) throw invalid(ERROR);
            return Optional.empty();
        }
        if (!row.hasManifest()) throw invalid(ERROR);
        var closed = row.getManifest();
        var fingerprint = HexFormat.of().formatHex(SourceAuthorityChecks.copyDigest(
                row.getCommitFingerprint().toByteArray(), "Lance original publication"));
        return Optional.of(new Parent(fingerprint, manifest(row.getDatasetUri(), fingerprint, scope, closed)));
    }

    private static ExactReceipt manifest(String dataset, String fingerprint, String scope, LanceClosedDataFile closed) {
        // This is the canonical NativeAcceptedRoot path, never a lookup of the current provider object.
        var uri = dataset + "/_pangrova/prepared/" + fingerprint + ".manifest";
        var digest = SourceAuthorityChecks.copyDigest(closed.getSha256().toByteArray(), "Lance manifest");
        try {
            var revision = new ExactObjectRevision(StorageObjectScope.requireRemoteProvider(uri), scope,
                    closed.getObjectKey(), closed.getVersionId(), closed.getSizeBytes());
            if (!revision.matchesLocation(uri, closed.getSizeBytes())) throw invalid(ERROR);
            return new ExactReceipt(uri, revision, HexFormat.of().formatHex(digest));
        } catch (IllegalArgumentException invalidObject) {
            throw invalid(ERROR);
        }
    }

    /** A Stage permit already identifies the exact table. Never resolve a replacement under its old name. */
    public Observed read(SourceCoordinatorActor actor, Destination target, Instant deadline,
            MetaCallDeadline workflow) {
        var name = new Name(target.tenant(), target.principal(), target.authorizationRevision(), target.catalog(),
                target.catalogIncarnation(), target.catalogRevision(), target.schema(), target.table());
        var uuid = ByteBuffer.allocate(16).putLong(target.tableId().getMostSignificantBits())
                .putLong(target.tableId().getLeastSignificantBits());
        var request = request(actor, name, deadline).setTableUuid(ByteString.copyFrom(uuid.array()))
                .setPhysicalId(target.physicalId()).setDatasetUri(target.datasetUri()).build();
        return read(request, deadline, workflow);
    }

    /** Internal original APPEND owner. A member selection returns one immutable observer-frame pointer;
     * never treat the frame itself, a filename, or this response as membership authorization. */
    public record AppendRead(Observed creator, Optional<org.pangrova.metastore.api.ImmutableRootRef.ObjectRef> frame) {}

    public AppendRead originalAppend(SourceCoordinatorActor actor, Name name, Observed parent,
            SourcePublicationIntentCodec.Write write, String allocation,
            org.pangrova.protocol.meta.v1.LanceBlobAppendOriginal exact, Instant deadline, MetaCallDeadline workflow) {
        var basis=parent.blobParent().orElseThrow();var id=write.source();
        if (!id.tenant().equals(name.tenant()) || !id.catalog().equals(name.catalog())
                || !id.schema().equals(name.schema()) || !id.table().equals(name.table())
                || !id.tableId().equals(parent.physicalId()) || !id.datasetUri().equals(parent.uri())
                || !id.exactStorageScopeSha256().equals(parent.storageScope()) || !write.principal().equals(name.principal())
                || !write.owner().anchor().ownerId().equals(actor.coordinatorId())
                || !write.owner().anchor().ownerIncarnation().equals(actor.coordinatorIncarnation())
                || write.baseVersion()!=parent.version() || write.baseHeadRevision()!=parent.revision()
                || !exact.getExecutionId().equals(write.owner().anchor().executionId())
                || !digest(exact.getCurrentWriteFingerprint()).equals(write.fingerprint())
                || !digest(exact.getSourceFingerprint()).equals(basis.fingerprint())
                || !digest(exact.getAllocationSha256()).equals(allocation) || exact.getSourceVersion()<=0
                || exact.getSourceVersion()>parent.version() || !exact.getUnknownFields().asMap().isEmpty()) throw invalid(ERROR);
        var request=request(actor,name,deadline).setTableUuid(id(parent.uuid())).setPhysicalId(parent.physicalId())
                .setDatasetUri(parent.uri()).setOriginalAppend(exact).build();
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(),MAX_FRAME);
        workflow.limit(deadline);
        var response=MetaClient.unary(channel,method,request,MAX_FRAME,workflow);
        var creator=decode(response,request,deadline,workflow);var row=response.getObservation();
        var b=creator.blobParent().orElseThrow();
        if (creator.version()!=exact.getSourceVersion() || !creator.schema().equals(parent.schema())
                || !creator.document().equals(parent.document()) || !creator.storageScope().equals(parent.storageScope())
                || !creator.uuid().equals(parent.uuid()) || creator.generation()!=parent.generation()) throw invalid(ERROR);
        if (!exact.hasMember()) {
            if (!exact.hasExpectedPackReceiptSha256() || exact.getExpectedPackReceiptSha256().size()!=32
                    || creator.version()>=parent.version()) throw invalid(ERROR);
            return new AppendRead(creator,Optional.empty());
        }
        var m=exact.getMember();
        if (m.getCreatedVersion()!=creator.version() || !digest(m.getCreatedFingerprint()).equals(b.fingerprint())) throw invalid(ERROR);
        return withFrame(creator,row);
    }

    private static AppendRead withFrame(Observed creator,LanceDeclarationObservation row) {
        var ref=row.getOriginalExtentReceiptFrame();
        if (!ref.getUnknownFields().asMap().isEmpty() || ref.getSizeBytes()<=0 || ref.getSizeBytes()>400L*1024)
            throw invalid(ERROR);
        var provider=switch(ref.getProvider()) {
            case 1 -> org.pangrova.common.enums.StorageType.S3; case 2 -> org.pangrova.common.enums.StorageType.OSS;
            default -> throw invalid(ERROR);
        };
        var sha=digest(ref.getContentSha256());var rev=new ExactObjectRevision(provider,digest(ref.getScopeSha256()),
                ref.getObjectKey(),ref.getVersionId(),ref.getSizeBytes());
        return new AppendRead(creator,Optional.of(new org.pangrova.metastore.api.ImmutableRootRef.ObjectRef(rev,sha)));
    }

    /** No member/frame may be observed without the real original SQL reader receipt. */
    public AppendRead originalReader(SourceCoordinatorActor actor, LanceBlobReaderClient.Pin pin,
            String physicalId,String uri,Optional<org.pangrova.protocol.meta.v1.LanceBlobReaderAncestor> ancestor,
            Optional<org.pangrova.protocol.meta.v1.LanceBlobAppendMember> member,Instant deadline,MetaCallDeadline workflow) {
        var i=pin.request();var exact=pin.selector();long version=i.snapshot();
        boolean resolveRoot=ancestor.isEmpty() && member.isEmpty() && physicalId.isEmpty() && uri.isEmpty();
        if (!i.owner().anchor().ownerId().equals(actor.coordinatorId()) || !i.owner().anchor().ownerIncarnation().equals(actor.coordinatorIncarnation())
                || ancestor.isPresent() && member.isPresent() || !resolveRoot && (physicalId.isBlank() || !uri.endsWith("/"+physicalId+".lance"))) throw invalid(ERROR);
        if (ancestor.isPresent()) {
            var a=ancestor.orElseThrow();version=a.getSourceVersion();
            if (version<=0 || version>=i.snapshot() || a.getExpectedPackReceiptSha256().size()!=32) throw invalid(ERROR);
            exact.setAncestor(a);
        } else if (member.isPresent()) {
            var m=member.orElseThrow();version=m.getCreatedVersion();
            if (version<=0||version>i.snapshot()||m.getCreatedFingerprint().size()!=32) throw invalid(ERROR);
            exact.setMember(m);
        }else exact.setRetainedRoot(true);
        var name=new Name(i.tenant(),i.actor(),i.authorizationRevision(),i.catalog(),i.incarnation(),i.catalogRevision(),i.schema(),i.table());
        var request=request(actor,name,deadline).setTableUuid(id(i.uuid())).setPhysicalId(physicalId).setDatasetUri(uri).setOriginalBlobReader(exact).build();
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(),MAX_FRAME);
        workflow.limit(deadline);var response=MetaClient.unary(channel,method,request,MAX_FRAME,workflow);
        var observed=decode(response,request,deadline,workflow);var b=observed.blobParent().orElseThrow();
        if (observed.version()!=version || b.field()!=i.field() || member.isPresent() &&
                !digest(member.orElseThrow().getCreatedFingerprint()).equals(b.fingerprint())) throw invalid(ERROR);
        return member.isPresent()?withFrame(observed,response.getObservation()):new AppendRead(observed,Optional.empty());
    }

    public record AuditedVersion(long version, long rows, long verifiedMedia) {}
    public record ReleaseQuery(long parentVersion,String childExecution,long acquisitionAclRevision) {}
    public record ReleasedInput(long acquiredRevision,long retiredAnchorRevision,long terminalTimestampMillis) {}
    public record BlobVersionAudit(long headVersion, long retainedMediaPins, java.util.List<AuditedVersion> versions,
            java.util.Optional<ReleasedInput> release) {
        public BlobVersionAudit { versions = java.util.List.copyOf(versions); }
    }

    /** A complete bounded census at one exact authorized Raft cut, never an object read or a pin grant. */
    public BlobVersionAudit blobVersionAudit(SourceCoordinatorActor actor, Name name, UUID uuid, String physicalId,
            String datasetUri, long version, String fingerprint, java.util.Optional<ReleaseQuery> released,
            Instant deadline, MetaCallDeadline workflow) {
        if (version < 1 || version > 64 || !fingerprint.matches("[0-9a-f]{64}")) throw invalid(ERROR);
        var audit = org.pangrova.protocol.meta.v1.LanceBlobVersionAuditQuery.newBuilder()
                .setExpectedHeadVersion(version).setExpectedHeadFingerprint(ByteString.copyFrom(HexFormat.of().parseHex(fingerprint)));
        released.ifPresent(r -> {
            if (r.parentVersion()<=0 || r.parentVersion()>=version || r.childExecution().isBlank()
                    || r.acquisitionAclRevision()<=0 || r.acquisitionAclRevision()>name.authorizationRevision()) throw invalid(ERROR);
            audit.setReleasedInput(org.pangrova.protocol.meta.v1.LanceBlobVersionAuditQuery.ReleasedInput.newBuilder()
                    .setParentVersion(r.parentVersion()).setOriginalChildExecution(r.childExecution())
                    .setAcquisitionAclRevision(r.acquisitionAclRevision()));
        });
        var request = request(actor,name,deadline).setTableUuid(id(uuid)).setPhysicalId(physicalId).setDatasetUri(datasetUri)
                .setOriginalBlobVersionAudit(audit).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(),MAX_FRAME);
        workflow.limit(deadline);
        var result = MetaClient.unary(channel,method,request,MAX_FRAME,workflow);
        if (result.hasUnavailable()) throw new IllegalStateException("Original Blob version audit unavailable: "
                + SourceAuthorityChecks.requireReason(result.getUnavailable()));
        var row = result.getObservation();
        if (!result.hasObservation() || !row.hasOriginalBlobVersionAudit()
                || !row.toBuilder().clearApplied().clearObservedAt().clearObservationExpiresAt().clearOriginalBlobVersionAudit()
                    .build().equals(LanceDeclarationObservation.getDefaultInstance())) throw invalid(ERROR);
        var cut=ReadObservationChecks.requireObservation(route,row.getApplied(),row.getObservedAt(),deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(cut,row.getObservationExpiresAt(),deadline,ERROR));
        var counts = row.getOriginalBlobVersionAudit();
        if (!counts.getUnknownFields().asMap().isEmpty() || counts.getSelectedHeadVersion()!=version
                || counts.getVersionsCount()!=version || counts.getRetainedMediaPins()<0
                || counts.getRetainedMediaPins()>row.getApplied().getIndex()
                || !counts.getRequestSha256().equals(ByteString.copyFrom(Sha256Digests.sha256().digest(request.toByteArray())))) {
            throw invalid(ERROR);
        }
        var versions = new java.util.ArrayList<AuditedVersion>();
        for (var original : counts.getVersionsList()) {
            if (!original.getUnknownFields().asMap().isEmpty() || original.getSourceVersion()!=versions.size()+1L
                    || original.getRowCount()<0 || original.getVerifiedMedia()<0 || original.getVerifiedMedia()>258) throw invalid(ERROR);
            versions.add(new AuditedVersion(original.getSourceVersion(), original.getRowCount(), original.getVerifiedMedia()));
        }
        if (counts.hasReleasedInput()!=released.isPresent()) throw invalid(ERROR);
        java.util.Optional<ReleasedInput> receipt=java.util.Optional.empty();
        if (counts.hasReleasedInput()) {
            var r=counts.getReleasedInput();
            if (!r.getUnknownFields().asMap().isEmpty() || r.getAcquiredRevision()<=0
                    || r.getAcquiredRevision()>=r.getRetiredAnchorRevision()
                    || r.getRetiredAnchorRevision()>row.getApplied().getIndex()
                    || r.getTerminalTimestampMs()<=0 || r.getTerminalTimestampMs()>cut.toEpochMilli()) throw invalid(ERROR);
            receipt=java.util.Optional.of(new ReleasedInput(r.getAcquiredRevision(),r.getRetiredAnchorRevision(),r.getTerminalTimestampMs()));
        }
        return new BlobVersionAudit(version,counts.getRetainedMediaPins(),versions,receipt);
    }

    /** Positive historical receipt plus the original terminal-retirement CAS for this actual SQL pin. */
    public java.util.Optional<ReleasedInput> releasedBlob(SourceCoordinatorActor actor,Name name,LanceBlobReaderClient.Pin pin,String physical,String uri,
            String fingerprint,Instant deadline,MetaCallDeadline workflow) {
        var q=pin.request();
        if(q.purpose()!=1 || !q.tenant().equals(name.tenant()) || !q.actor().equals(name.principal())
                || !q.catalog().equals(name.catalog()) || !q.schema().equals(name.schema()) || !q.table().equals(name.table())
                || !q.incarnation().equals(name.catalogIncarnation()) || q.catalogRevision()!=name.catalogRevision()
                || q.authorizationRevision()>name.authorizationRevision() || physical.isBlank() || !uri.endsWith("/"+physical+".lance"))throw invalid(ERROR);
        var selected=pin.selector().setReleasedPublicRoot(org.pangrova.protocol.meta.v1.LanceBlobSqlReleased.newBuilder()
                .setOriginalAuthorizationRevision(q.authorizationRevision()).setExpectedSourceFingerprint(ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(fingerprint))));
        var request=request(actor,name,deadline).setTableUuid(id(q.uuid())).setPhysicalId(physical).setDatasetUri(uri).setOriginalBlobReader(selected).build();
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),ReadLanceDeclarationResponse.parser(),MAX_FRAME);
        workflow.limit(deadline);var response=MetaClient.unary(channel,method,request,MAX_FRAME,workflow);var row=response.getObservation();
        if(response.hasUnavailable())return java.util.Optional.empty(); // Unknown is never evidence of retirement.
        if(!response.hasObservation() || !row.getSelection().equals(request) || !row.hasOriginalSqlBlobRelease()
                || !row.toBuilder().clearSelection().clearApplied().clearObservedAt().clearObservationExpiresAt().clearOriginalSqlBlobRelease()
                    .build().equals(LanceDeclarationObservation.getDefaultInstance()))throw invalid(ERROR);
        var cut=ReadObservationChecks.requireReadCut(route,request.getRoute(),row.getApplied(),row.getObservedAt(),deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(cut,row.getObservationExpiresAt(),deadline,ERROR));
        var r=row.getOriginalSqlBlobRelease();
        if(!r.getUnknownFields().asMap().isEmpty() || r.getAcquiredRevision()!=pin.revision() || r.getAcquiredRevision()<=0
                || r.getRetiredAnchorRevision()<=r.getAcquiredRevision() || r.getRetiredAnchorRevision()>row.getApplied().getIndex()
                || r.getTerminalTimestampMs()<=0 || r.getTerminalTimestampMs()>cut.toEpochMilli())throw invalid(ERROR);
        return java.util.Optional.of(new ReleasedInput(r.getAcquiredRevision(),r.getRetiredAnchorRevision(),r.getTerminalTimestampMs()));
    }

    public record LogicalBlobField(UUID source,int field) {}
    /** Logical identity only. A subsequent original reader acquire must bind exactly this source UUID and Native field. */
    public LogicalBlobField logicalBlobField(SourceCoordinatorActor actor,Name name,String execution,String acceptance,
            long version,String column,Instant deadline,MetaCallDeadline workflow) {
        if(version<=0||column.isBlank()||column.length()>256||column.equals("*"))throw invalid(ERROR);
        var selector=org.pangrova.protocol.meta.v1.LanceBlobReaderSelection.newBuilder().setExecutionId(execution)
                .setOriginalAcceptanceSha256(ByteString.copyFrom(SourceCatalogIntentCodec.digestBytes(acceptance)))
                .setRetainedVersion(version).setOriginalSqlFieldName(column);
        var request=request(actor,name,deadline).setOriginalBlobReader(selector).build();
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),ReadLanceDeclarationResponse.parser(),MAX_FRAME);
        workflow.limit(deadline);
        var response=MetaClient.unary(channel,method,request,MAX_FRAME,workflow);var row=response.getObservation();
        if(!response.hasObservation()||!row.getSelection().equals(request)||!row.hasOriginalSqlBlobField()
                || !row.toBuilder().clearSelection().clearApplied().clearObservedAt().clearObservationExpiresAt().clearOriginalSqlBlobField()
                    .build().equals(LanceDeclarationObservation.getDefaultInstance())) throw invalid(ERROR);
        var cut=ReadObservationChecks.requireReadCut(route,request.getRoute(),row.getApplied(),row.getObservedAt(),deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(cut,row.getObservationExpiresAt(),deadline,ERROR));
        var identity=row.getOriginalSqlBlobField();
        if(!identity.getUnknownFields().asMap().isEmpty()||identity.getSourceTableUuid().size()!=16||identity.getNativeFieldId()<0)throw invalid(ERROR);
        var bytes=identity.getSourceTableUuid().asReadOnlyByteBuffer();var uuid=new UUID(bytes.getLong(),bytes.getLong());
        if(uuid.equals(new UUID(0,0)))throw invalid(ERROR);
        return new LogicalBlobField(uuid,identity.getNativeFieldId());
    }

    public record BlobCustodyCounts(long declaredRevision, long allocated, long accepted) {}

    /** Only three original lifetime counters. Never decodes this response as a table or a read grant. */
    public BlobCustodyCounts blobCustodyCounts(SourceCoordinatorActor actor, Name name, UUID uuid,
            String physicalId, String datasetUri, Instant deadline, MetaCallDeadline workflow) {
        var original = request(actor,name,deadline).setTableUuid(id(uuid)).setPhysicalId(physicalId)
                .setDatasetUri(datasetUri).setOriginalBlobCustodyCounts(true).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(),MAX_FRAME);
        workflow.limit(deadline);
        var result = MetaClient.unary(channel,method,original,MAX_FRAME,workflow);
        if (result.hasUnavailable()) throw new IllegalStateException("Blob custody unavailable: "
                + SourceAuthorityChecks.requireReason(result.getUnavailable()));
        var row=result.getObservation();
        if (!result.hasObservation() || !row.getSelection().equals(original) || !row.hasBlobCustodyCounts()
                || !row.toBuilder().clearSelection().clearApplied().clearObservedAt().clearObservationExpiresAt()
                    .clearBlobCustodyCounts().build().equals(LanceDeclarationObservation.getDefaultInstance())) throw invalid(ERROR);
        var cut=ReadObservationChecks.requireReadCut(route,row.getSelection().getRoute(),row.getApplied(),row.getObservedAt(),deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(cut,row.getObservationExpiresAt(),deadline,ERROR));
        var counts=row.getBlobCustodyCounts();
        if (!counts.getUnknownFields().asMap().isEmpty() || counts.getDeclaredRevision()<=0
                || counts.getDeclaredRevision()>row.getApplied().getIndex() || counts.getAllocated()<0
                || counts.getAccepted()<0 || counts.getAccepted()>counts.getAllocated()
                || counts.getAllocated()>row.getApplied().getIndex()-counts.getDeclaredRevision()) throw invalid(ERROR);
        return new BlobCustodyCounts(counts.getDeclaredRevision(),counts.getAllocated(),counts.getAccepted());
    }

    /** Resolve the originally authorized name before opening a statement-local metadata lease. */
    public Observed read(SourceCoordinatorActor actor, Name name, Instant deadline, MetaCallDeadline workflow) {
        return read(request(actor, name, deadline).build(), deadline, workflow);
    }

    /** Only foreground ordinary INSERT may project a renamed parent into a write handle. */
    public Observed readInsert(SourceCoordinatorActor actor, Name name, Instant deadline, MetaCallDeadline workflow) {
        return read(request(actor, name, deadline).build(), deadline, workflow, true);
    }

    ReadLanceDeclarationRequest.Builder request(SourceCoordinatorActor actor, Name target, Instant deadline) {
        return ReadLanceDeclarationRequest.newBuilder().setRoute(route).setCoordinatorId(actor.coordinatorId())
                .setIncarnation(actor.coordinatorIncarnation()).setTenant(target.tenant()).setPrincipal(target.principal())
                .setAuthorizationRevision(target.authorizationRevision()).setCatalog(target.catalog())
                .setCatalogIncarnation(target.catalogIncarnation()).setCatalogRevision(target.catalogRevision())
                .setSchema(target.schema()).setTable(target.table())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
    }

    public record BlobAcceptance(String queryId, String commitFingerprint, long version, long rows, int fieldId,
                                 String uri, String storageScope, String manifestSha256, boolean currentHead,
                                 ExactReceipt manifest, Optional<RetentionOrigin> retention, Optional<RetentionHead> head,
                                 Optional<OriginalStageProof> originalStage) {}

    public record OriginalStageProof(String stageRequest, String retirement, String candidateObservation) {}

    /** Original declaration plus the real accepted head coordinates, never the ordinary-write payload digest. */
    public record RetentionHead(UUID tableUuid, String physicalId, long generation, long revision,
            ByteString schema, ByteString declaration) {}

    public BlobAcceptance currentBlobForRetention(SourceCoordinatorActor actor, Name name, Instant deadline,
            MetaCallDeadline workflow) {
        return blob(actor, name, 0, Optional.empty(), Optional.empty(), true, deadline, workflow);
    }

    /** Exact Raft acceptance time and Native pack pointer. This metadata cannot authorize provider I/O. */
    public record RetentionOrigin(Instant acceptedAt, long acceptedRevision, Optional<String> parentFingerprint,
            ExactReceipt pack, Optional<String> parentPackSha256, String indexSha256, long indexBytes, java.util.OptionalLong liveRevision) {}

    /** Resolve a single accepted original in its current catalog generation, without disclosing other publications. */
    public BlobAcceptance acceptedBlob(SourceCoordinatorActor actor, Name name, long version,
            Optional<String> execution, Optional<String> fingerprint, Instant deadline, MetaCallDeadline workflow) {
        if (version <= 0 || execution.isPresent() == fingerprint.isPresent()) throw invalid(ERROR);
        return blob(actor, name, version, execution, fingerprint, false, deadline, workflow);
    }

    /** Resolve one accepted table version under its original writer and current catalog ACL. */
    public BlobAcceptance retainedBlob(SourceCoordinatorActor actor, Name name, long version,
            Instant deadline, MetaCallDeadline workflow) {
        if (version <= 0) throw invalid(ERROR);
        return blob(actor, name, version, Optional.empty(), Optional.empty(), true, deadline, workflow);
    }

    private BlobAcceptance blob(SourceCoordinatorActor actor, Name name, long version,
            Optional<String> execution, Optional<String> fingerprint, boolean retained,
            Instant deadline, MetaCallDeadline workflow) {
        var selected = request(actor, name, deadline).build();
        var call = ReadLanceBlobAcceptanceRequest.newBuilder().setSelection(selected).setVersion(version);
        boolean current = retained && version == 0;
        if (current) call.setAcceptedCurrent(true);
        else if (retained) call.setAcceptedVersion(true);
        execution.ifPresent(call::setExecutionId);
        fingerprint.ifPresent(value -> call.setFingerprint(ByteString.copyFrom(digestBytes(value))));
        var original = call.build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceBlobAcceptanceMethod(),
                ReadLanceBlobAcceptanceResponse.parser(), MAX_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, original, MAX_FRAME, workflow);
        if (response.hasUnavailable()) {
            throw new IllegalStateException("Lance accepted Blob refused "
                    + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var row = response.getObservation();
        if (!response.hasObservation() || !row.getOriginal().equals(original)
                || row.getRows() <= 0 || !row.hasBlobFieldId() || row.getBlobFieldId() < 0
                || row.getDatasetUri().isBlank() || row.getExecutionId().isBlank()
                || execution.isPresent() && !row.getExecutionId().equals(original.getExecutionId())
                || fingerprint.isPresent() && !row.getFingerprint().equals(original.getFingerprint())) {
            throw invalid(ERROR);
        }
        var observed = ReadObservationChecks.requireReadCut(route, selected.getRoute(),
                row.getApplied(), row.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed, row.getObservationExpiresAt(), deadline, ERROR));
        var hex = HexFormat.of();
        var originalFingerprint = hex.formatHex(SourceAuthorityChecks.copyDigest(
                row.getFingerprint().toByteArray(), "Lance original fingerprint"));
        var scope = hex.formatHex(SourceAuthorityChecks.copyDigest(row.getStorageScopeSha256().toByteArray(),
                "Lance original storage"));
        if (!row.hasManifest() || row.getManifest().getSizeBytes() <= 0
                || row.getManifest().getSizeBytes() > 256L * 1024 * 1024
                || !row.getManifest().getSha256().equals(row.getManifestSha256())) throw invalid(ERROR);
        var closed = manifest(row.getDatasetUri(), originalFingerprint, scope, row.getManifest());
        if (row.hasRetentionOrigin() != retained || row.hasRetentionHead() != current) throw invalid(ERROR);
        Optional<RetentionHead> head = Optional.empty();
        if (current) {
            var meta = row.getRetentionHead();
            version = meta.getVersion();
            if (!row.getCurrentHead() || version <= 0 || version == Long.MAX_VALUE || !row.getDatasetUri().startsWith("s3://")
                    || meta.getHeadRevision() != version + 1 || meta.getGeneration() <= 0
                    || meta.getPhysicalId().isBlank() || meta.getTableUuid().size() != 16
                    || !row.getDatasetUri().endsWith("/" + meta.getPhysicalId() + ".lance")
                    || meta.getSchemaSha256().size() != 32 || meta.getDeclaration().isEmpty()
                    || meta.getDeclaration().size() > MAX_DOCUMENT || !meta.getDeclarationSha256().equals(
                            ByteString.copyFrom(Sha256Digests.sha256().digest(meta.getDeclaration().toByteArray())))) {
                throw invalid(ERROR);
            }
            var bytes = meta.getTableUuid().asReadOnlyByteBuffer();
            var uuid = new UUID(bytes.getLong(), bytes.getLong());
            if (uuid.version() != 8 || uuid.variant() != 2) throw invalid(ERROR);
            head = Optional.of(new RetentionHead(uuid, meta.getPhysicalId(), meta.getGeneration(),
                    meta.getHeadRevision(), meta.getSchemaSha256(), meta.getDeclaration()));
        }
        var origin = retained ? Optional.of(retention(row.getRetentionOrigin(), version, originalFingerprint,
                row.getDatasetUri(), scope, observed, row.getApplied().getIndex())) : Optional.<RetentionOrigin>empty();
        if (row.hasOriginalStageProof()!=(execution.isPresent() || fingerprint.isPresent())) throw invalid(ERROR);
        var proof=row.getOriginalStageProof();
        if (!proof.getUnknownFields().asMap().isEmpty()) throw invalid(ERROR);
        var originalStage=row.hasOriginalStageProof()?Optional.of(new OriginalStageProof(digest(proof.getStageRequestSha256()),
                digest(proof.getVerifiedRetirementSha256()),digest(proof.getCandidateObservationSha256()))):Optional.<OriginalStageProof>empty();
        workflow.requireLive();
        return new BlobAcceptance(row.getExecutionId(), originalFingerprint, version, row.getRows(),
                row.getBlobFieldId(), row.getDatasetUri(), scope, closed.sha256(), row.getCurrentHead(), closed, origin, head, originalStage);
    }

    private static RetentionOrigin retention(org.pangrova.protocol.meta.v1.LanceBlobRetentionOrigin proof,
            long version, String fingerprint, String dataset, String scope, Instant observed, long applied) {
        if (!proof.hasAcceptedAt() || proof.getAcceptedRevision() <= 0
                || Long.compareUnsigned(proof.getAcceptedRevision(), applied) > 0 || !proof.hasExtentPack()) {
            throw invalid(ERROR);
        }
        var accepted = MetaWireCodec.decodeInstant(proof.getAcceptedAt());
        var pack = proof.getExtentPack();
        long indexBytes = proof.getPackIndexBytes();
        if (accepted.isAfter(observed) || indexBytes <= 0 || indexBytes > 64 * 1024
                || pack.getSizeBytes() <= indexBytes || pack.getSizeBytes() > 1024 * 1024
                || (version == 1) != proof.getParentFingerprint().isEmpty()
                || proof.getParentFingerprint().isEmpty() != proof.getParentPackSha256().isEmpty()) throw invalid(ERROR);
        var hex = HexFormat.of();
        var packSha = hex.formatHex(SourceAuthorityChecks.copyDigest(pack.getSha256().toByteArray(), "Blob extent pack"));
        var indexSha = hex.formatHex(SourceAuthorityChecks.copyDigest(proof.getPackIndexSha256().toByteArray(), "Blob extent index"));
        var parent = optionalSha(proof.getParentFingerprint());
        var parentPack = optionalSha(proof.getParentPackSha256());
        if (parent.filter(fingerprint::equals).isPresent() || parentPack.filter(packSha::equals).isPresent()) throw invalid(ERROR);
        String uri = dataset + "/_pangrova/blob-extents/" + fingerprint + "/" + packSha + ".bin";
        var revision = new ExactObjectRevision(StorageObjectScope.requireRemoteProvider(uri), scope,
                pack.getObjectKey(), pack.getVersionId(), pack.getSizeBytes());
        if (!revision.matchesLocation(uri, pack.getSizeBytes())) throw invalid(ERROR);
        if(proof.hasOriginalLiveRevision() && proof.getOriginalLiveRevision()!=proof.getAcceptedRevision())throw invalid(ERROR);
        var live=proof.hasOriginalLiveRevision()?java.util.OptionalLong.of(proof.getOriginalLiveRevision()):java.util.OptionalLong.empty();
        return new RetentionOrigin(accepted, proof.getAcceptedRevision(), parent,
                new ExactReceipt(uri, revision, packSha), parentPack, indexSha, indexBytes,live);
    }

    private static Optional<String> optionalSha(ByteString bytes) {
        return bytes.isEmpty() ? Optional.empty() : Optional.of(HexFormat.of().formatHex(
                SourceAuthorityChecks.copyDigest(bytes.toByteArray(), "original Blob ancestry")));
    }

    /** Only the admitted table, task owner, current ACL and original run may borrow physical members. */
    public record Maintenance(Name name, UUID table, String physicalId, String datasetUri,
                              UUID run, long epoch, long fence,
                              String catalogSha256, String tableSha256, String securitySha256) {
        public Maintenance {
            if (epoch <= 0 || fence <= 0 || physicalId.isBlank() || datasetUri.isBlank()) throw invalid(ERROR);
        }
    }

    /** Exact DATA members and INDEX objects are disjoint. An index is never a DATA read grant. */
    public record Source(Observed head, List<ExactReceipt> data, List<ExactReceipt> indexes) {
        public Source(Observed head, List<ExactReceipt> data) {
            this(head, data, List.of());
        }

        public Source {
            data = List.copyOf(data);
            indexes = List.copyOf(indexes);
            if (indexes.size() > MAX_BTREE_MEMBERS || !indexes.isEmpty() && data.isEmpty()) throw invalid(ERROR);
            if (head.parent().isEmpty() || head.version() <= 0 || head.rows() < 0
                    || data.isEmpty() && head.rows() != 0 || data.size() > MAX_MEMBERS) throw invalid(ERROR);
        }
    }

    private static ByteString id(UUID value) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array());
    }

    /** Only the registered physical identity can be inspected before the table run is admitted. */
    public record Candidate(Observed head, int members) {}

    public Candidate compactionCandidate(SourceCoordinatorActor actor, Name name, String physicalId,
            String datasetUri, Instant deadline, MetaCallDeadline workflow) {
        var uuid = originalPhysicalUuid(name.tenant(), name.catalog(), name.catalogIncarnation(), physicalId, 1);
        var selected = request(actor, name, deadline).setCompactionCandidate(true).setTableUuid(id(uuid))
                .setPhysicalId(physicalId).setDatasetUri(datasetUri).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(), MAX_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, selected, MAX_FRAME, workflow);
        var head = decode(response, selected, deadline, workflow);
        return new Candidate(head, response.getObservation().getCompactionMembers());
    }

    public Source maintenance(SourceCoordinatorActor actor, Maintenance original, Instant deadline,
            MetaCallDeadline workflow) {
        var selected = request(actor, original.name(), deadline).setTableUuid(id(original.table()))
                .setPhysicalId(original.physicalId()).setDatasetUri(original.datasetUri()).build();
        var call = ReadLanceMaintenanceSourceRequest.newBuilder().setSelection(selected)
                .setRunUuid(id(original.run())).setTableEpoch(original.epoch()).setExecutionFence(original.fence())
                .setCatalogSha256(ByteString.copyFrom(digestBytes(original.catalogSha256())))
                .setTableSha256(ByteString.copyFrom(digestBytes(original.tableSha256())))
                .setSecuritySha256(ByteString.copyFrom(digestBytes(original.securitySha256()))).build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceMaintenanceSourceMethod(),
                ReadLanceDeclarationResponse.parser(), MAX_MAINTENANCE_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, call, MAX_MAINTENANCE_FRAME, workflow);
        var head = decode(response, selected, deadline, workflow);
        var row = response.getObservation();
        if (!row.hasMaintenance() || !call.equals(row.getMaintenance()) || row.getDataFilesCount() == 0
                || row.getDataFilesCount() > MAX_MEMBERS) throw invalid(ERROR);
        var members = members(head, row);
        workflow.requireLive();
        return new Source(head, members);
    }


    /** Resolve only the signed logical CREATE, never return object receipts or an SDK credential. */
    public LanceOfficialBtreeSource locateOriginalOssBtree(SourceCoordinatorActor actor,LanceOfficialBtreeSource.Logical original,
            Instant deadline,MetaCallDeadline workflow) {
        var owner=original.owner();var name=original.name();
        if(!owner.anchor().ownerId().equals(actor.coordinatorId()) || !owner.anchor().ownerIncarnation().equals(actor.coordinatorIncarnation())
                || !owner.coordinatorCertificate().equals(HexFormat.of().formatHex(actor.certificateSha256())) || owner.enrollmentRevision()!=actor.enrollmentRevision())
            throw invalid(ERROR);
        var selected=request(actor,name,deadline).setOriginalOssBtreeDdl(original.canonical()).build();
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),ReadLanceDeclarationResponse.parser(),MAX_FRAME);
        workflow.limit(deadline);var response=MetaClient.unary(channel,method,selected,MAX_FRAME,workflow);var row=response.getObservation();
        if(!response.hasObservation() || !row.getSelection().equals(selected) || row.getVersion()!=original.version()
                || row.getHeadRevision()!=row.getVersion()+1 || row.getTableUuid().size()!=16 || row.getGeneration()<=0
                || !row.getDatasetUri().startsWith("oss://") || !row.getDatasetUri().endsWith("/"+row.getPhysicalId()+".lance")
                || !row.toBuilder().clearSelection().clearApplied().clearObservedAt().clearObservationExpiresAt()
                    .clearTableUuid().clearPhysicalId().clearDatasetUri().clearExactStorageScopeSha256().clearGeneration().clearVersion()
                    .clearHeadRevision().clearCommitFingerprint().build().equals(LanceDeclarationObservation.getDefaultInstance())) throw invalid(ERROR);
        var at=ReadObservationChecks.requireReadCut(route,row.getSelection().getRoute(),row.getApplied(),row.getObservedAt(),deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(at,row.getObservationExpiresAt(),deadline,ERROR));
        var src=new SourcePublicationIntentCodec.SourceIdentity(name.tenant(),name.catalog(),name.schema(),name.table(),row.getPhysicalId(),
                row.getDatasetUri(),name.catalogIncarnation(),row.getGeneration(),name.catalogRevision(),digest(row.getExactStorageScopeSha256()));
        if(!row.getTableUuid().equals(id(originalPhysicalUuid(name.tenant(),name.catalog(),name.catalogIncarnation(),src.tableId(),src.generation()))))
            throw invalid(ERROR);
        workflow.requireLive();return new LanceOfficialBtreeSource(owner,original.acceptance(),name,src,original.index(),row.getVersion(),digest(row.getCommitFingerprint()));
    }

    /** Capture an already signed, live format-owned OSS CREATE on its known immutable parent. */
    public Source originalOssBtree(SourceCoordinatorActor actor,LanceOfficialBtreeSource original,
            Instant deadline,MetaCallDeadline workflow) {
        var s=original.source();
        if (!original.owner().anchor().ownerId().equals(actor.coordinatorId())
                || !original.owner().anchor().ownerIncarnation().equals(actor.coordinatorIncarnation())
                || !original.owner().coordinatorCertificate().equals(HexFormat.of().formatHex(actor.certificateSha256()))
                || original.owner().enrollmentRevision()!=actor.enrollmentRevision()) throw invalid(ERROR);
        UUID uuid=originalPhysicalUuid(s.tenant(),s.catalog(),s.deploymentIncarnation(),s.tableId(),s.generation());
        var selected=request(actor,original.name(),deadline).setTableUuid(id(uuid)).setPhysicalId(s.tableId())
                .setDatasetUri(s.datasetUri()).setOriginalOssBtreeDdl(original.canonical()).build();
        workflow.limit(deadline);
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(),MAX_MAINTENANCE_FRAME);
        var response=MetaClient.unary(channel,method,selected,MAX_MAINTENANCE_FRAME,workflow);
        var h=decode(response,selected,deadline,workflow);var row=response.getObservation();
        if (row.hasMaintenance() || !h.uuid().equals(uuid) || row.getDataFilesCount()==0 || row.getDataFilesCount()>MAX_MEMBERS)
            throw invalid(ERROR);
        var files=members(h,row);original.requireOriginal(h,files,row.getOriginalOssBtreeDataSha256());
        workflow.requireLive();return new Source(h,files);
    }

    /** Same principal, same authorization cut and original writer for every member of a sealed append chain. */
    public Source originalMembers(SourceCoordinatorActor actor, Name name, Observed expected, Instant deadline,
            MetaCallDeadline workflow) {
        var fingerprint = expected.parent().orElseThrow().fingerprint();
        var selected = request(actor, name, deadline).setTableUuid(id(expected.uuid()))
                .setPhysicalId(expected.physicalId()).setDatasetUri(expected.uri())
                .setOriginalVersion(expected.version()).setOriginalFingerprint(ByteString.copyFrom(digestBytes(fingerprint)))
                .build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(), MAX_MAINTENANCE_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, selected, MAX_MAINTENANCE_FRAME, workflow);
        var head = decode(response, selected, deadline, workflow);
        var row = response.getObservation();
        // Empty is meaningful only in response to this exact (version,fingerprint) selector,
        // after the server checked the elected zero-row sidecars, original publication and SQL journal.
        if (!head.equals(expected) || row.hasMaintenance()
                || row.getDataFilesCount() == 0 && head.rows() != 0
                || row.getDataFilesCount() > MAX_MEMBERS + MAX_BTREE_MEMBERS) throw invalid(ERROR);
        var result = exactMembers(head, row);
        workflow.requireLive();
        return result;
    }

    /** Reopen a single admitted logical hold without requiring INSERT or revealing any DATA member. */
    public Observed datasetDeclaration(SourceCoordinatorActor actor, Name name,
            TrainingDatasetClient.Observed dataset, Instant deadline, MetaCallDeadline workflow) {
        var request = held(actor, name, null, dataset, false, deadline);
        var original = read(request, deadline, workflow);
        requireDatasetOrigin(original, null, request);
        var hold = dataset.row().holds().stream().filter(h -> h.source().equals(name.catalog() + "."
                + name.schema() + "." + name.table())).findFirst().orElseThrow().lance().orElseThrow();
        if (!hold.physicalId().equals(original.physicalId()) || !hold.schema().equals(original.schema())
                || !original.uuid().equals(originalPhysicalUuid(name.tenant(), name.catalog(),
                        name.catalogIncarnation(), original.physicalId(), original.generation()))) throw invalid(ERROR);
        return original;
    }

    /** Resolves only the admitted Dataset's historical metadata; an empty data list here is not a physical observation. */
    public Observed datasetDeclaration(SourceCoordinatorActor actor, Name name, Observed current,
            TrainingDatasetClient.Observed dataset, Instant deadline, MetaCallDeadline workflow) {
        var request = held(actor, name, current, dataset, false, deadline);
        var original = read(request, deadline, workflow);
        requireDatasetOrigin(original, current, request);
        return original;
    }

    /** The stable UUID of the exact physical identity, identical to SourceIdentity.table_uuid (not a grant). */
    public static UUID originalPhysicalUuid(String tenant,String catalog,String incarnation,String physical,long generation){
        return org.pangrova.protocol.catalog.OriginalBlobReadControlCommand.tableUuid(tenant,catalog,incarnation,physical,generation);
    }

    /** Only an independently acquired Dataset read lease and its matching held immutable Blob source can use this selector. */
    public AppendRead datasetBlob(SourceCoordinatorActor actor, Name name, UUID tableUuid,String physicalId,String uri,
            TrainingDatasetClient.Observed dataset,TrainingDatasetClient.Lease lease,java.util.OptionalInt field,String column,boolean preparing,
            Optional<org.pangrova.protocol.meta.v1.LanceBlobReaderAncestor> ancestor,
            Optional<org.pangrova.protocol.meta.v1.LanceBlobAppendMember> member,Instant deadline,MetaCallDeadline workflow) {
        var row=dataset.row();var key=row.key();
        if (tableUuid.equals(new UUID(0,0)) || physicalId.isBlank() || !uri.endsWith("/"+physicalId+".lance")
                || field.isPresent() && field.getAsInt()<=0 || field.isEmpty() && (ancestor.isPresent() || member.isPresent()) || column.isBlank() || column.equals("*") || column.length()>256
                || ancestor.isPresent() && member.isPresent() || dataset.retired() || !dataset.physicalReadAuthorized()
                || row.control().stage()!=1 || !name.tenant().equals(key.tenant()) || dataset.authorizationRevision()!=name.authorizationRevision()
                || !lease.principal().equals(name.principal()) || !actor.coordinatorId().equals(lease.owner())
                || !actor.coordinatorIncarnation().equals(lease.incarnation()) || lease.status()!=(preparing?0:1)
                || row.control().reads().stream().filter(lease::equals).count()!=1)throw invalid(ERROR);
        String fqn=name.catalog()+"."+name.schema()+"."+name.table();
        var holds=row.holds().stream().filter(h->h.source().equals(fqn)&&h.phase()==TrainingDatasetClient.Phase.PINNED).toList();
        if(holds.size()!=1)throw invalid(ERROR);
        var hold=holds.get(0);var source=hold.lance().orElseThrow();
        if(!source.physicalId().equals(physicalId))throw invalid(ERROR);
        var selection=org.pangrova.protocol.meta.v1.LanceDatasetBlobRead.newBuilder()
                .setReadLeaseId(lease.id()).setReadLeaseIdentitySha256(lease.identity()).setFieldName(column).setPreparingPlan(preparing);
        field.ifPresent(selection::setFieldId);
        long version=source.snapshot();
        if(ancestor.isPresent()){
            var a=ancestor.orElseThrow();version=a.getSourceVersion();
            if(version<=0 || version>=source.snapshot() || a.getExpectedPackReceiptSha256().size()!=32)throw invalid(ERROR);
            selection.setAncestor(a);
        }else if(member.isPresent()){
            var m=member.orElseThrow();version=m.getCreatedVersion();
            if(version<=0 || version>source.snapshot() || m.getCreatedFingerprint().size()!=32)throw invalid(ERROR);
            selection.setMember(m);
        }else selection.setRetainedRoot(true);
        var original=org.pangrova.protocol.meta.v1.LanceDatasetOriginal.newBuilder().setDatasetCatalog(key.catalog())
                .setDatasetSchema(key.schema()).setDatasetName(key.dataset()).setDatasetVersion(key.version())
                .setOwner(source.owner()).setHoldSha256(hold.identity()).setSourceVersion(source.snapshot())
                .setMembershipSha256(source.membership()).setManifestSha256(source.manifest()).setOriginalBlobRead(selection);
        var request=request(actor,name,deadline).setTableUuid(id(tableUuid)).setPhysicalId(physicalId).setDatasetUri(uri)
                .setDatasetOriginal(original).build();
        var method=MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(),MAX_FRAME);
        workflow.limit(deadline);var response=MetaClient.unary(channel,method,request,MAX_FRAME,workflow);
        var head=decode(response,request,deadline,workflow);var b=head.blobParent().orElseThrow();
        if(head.version()!=version || !head.schema().equals(source.schema()) || !head.uuid().equals(tableUuid) || b.field()<=0 || field.isPresent() && b.field()!=field.getAsInt()
                || ancestor.isEmpty() && member.isEmpty() && (!digest(source.manifest()).equals(b.manifest().sha256())
                || !digest(source.membership()).equals(b.fingerprint())) || member.isPresent()
                && !digest(member.orElseThrow().getCreatedFingerprint()).equals(b.fingerprint()))throw invalid(ERROR);
        return member.isPresent()?withFrame(head,response.getObservation()):new AppendRead(head,Optional.empty());
    }

    /** Only a live held publication may expose the true original object roster, including a proved zero-row roster. */
    public Source datasetMembers(SourceCoordinatorActor actor, Name name, Observed current,
            TrainingDatasetClient.Observed dataset, Instant deadline, MetaCallDeadline workflow) {
        var request = held(actor, name, current, dataset, true, deadline);
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(), MAX_MAINTENANCE_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, request, MAX_MAINTENANCE_FRAME, workflow);
        var original = decode(response, request, deadline, workflow);
        requireDatasetOrigin(original, current, request);
        var row = response.getObservation();
        if (row.hasMaintenance() || row.getDataFilesCount() > MAX_MEMBERS + MAX_BTREE_MEMBERS
                || row.getDataFilesCount() == 0 && original.rows() != 0) throw invalid(ERROR);
        var source = exactMembers(original, row);
        workflow.requireLive();
        return source;
    }

    private ReadLanceDeclarationRequest held(SourceCoordinatorActor actor, Name name, Observed current,
            TrainingDatasetClient.Observed dataset, boolean members, Instant deadline) {
        var row = dataset.row();
        var key = row.key();
        if (dataset.revision() <= 0 || dataset.retired() || !name.tenant().equals(key.tenant())
                || !name.principal().equals(row.principal()) || name.authorizationRevision() != dataset.authorizationRevision()
                || members && !dataset.physicalReadAuthorized()) throw invalid(ERROR);
        String fqn = name.catalog() + "." + name.schema() + "." + name.table();
        var original = row.holds().stream().filter(h -> h.source().equals(fqn)).findFirst().orElseThrow();
        var selected = original.lance().orElseThrow();
        if (original.phase() == TrainingDatasetClient.Phase.ABSENT
                || members && original.phase() != TrainingDatasetClient.Phase.PINNED
                || current == null && members
                || current != null && (!selected.physicalId().equals(current.physicalId()) || selected.snapshot() > current.version()
                        || !current.schema().equals(selected.schema()))) throw invalid(ERROR);
        var claim = org.pangrova.protocol.meta.v1.LanceDatasetOriginal.newBuilder()
                .setDatasetCatalog(key.catalog()).setDatasetSchema(key.schema()).setDatasetName(key.dataset())
                .setDatasetVersion(key.version()).setOwner(selected.owner()).setHoldSha256(original.identity())
                .setSourceVersion(selected.snapshot()).setMembershipSha256(selected.membership())
                .setManifestSha256(selected.manifest()).setIncludeMembers(members);
        var request = request(actor, name, deadline).setDatasetOriginal(claim);
        if (current != null) request.setTableUuid(id(current.uuid())).setPhysicalId(current.physicalId()).setDatasetUri(current.uri());
        return request.build();
    }

    private static void requireDatasetOrigin(Observed historical, Observed current, ReadLanceDeclarationRequest request) {
        var held = request.getDatasetOriginal();
        var parent = historical.parent().orElseThrow();
        if (current != null && (!historical.uuid().equals(current.uuid()) || historical.generation() != current.generation()
                || !historical.schema().equals(current.schema()) || !historical.document().equals(current.document())
                || !historical.storageScope().equals(current.storageScope()))
                || historical.version() != held.getSourceVersion()
                || !parent.fingerprint().equals(HexFormat.of().formatHex(held.getMembershipSha256().toByteArray()))
                || !parent.manifest().sha256().equals(HexFormat.of().formatHex(held.getManifestSha256().toByteArray())))
            throw invalid(ERROR);
    }

    /** Only the original-member and held-dataset reads can include a signed OSS B-tree. */
    static Source exactMembers(Observed head, LanceDeclarationObservation row) {
        var base = java.net.URI.create(head.uri()).getRawPath().substring(1);
        var segment = org.pangrova.protocol.catalog.LanceScalarIndexProposal
                .originalIndexId(head.parent().orElseThrow().fingerprint());
        var prefix = "_indices/" + segment + "/";
        var data = row.toBuilder().clearDataFiles();
        var indexes = new java.util.TreeMap<String, ExactReceipt>();
        long bytes = 0;
        for (var file : row.getDataFilesList()) {
            var key = file.getObjectKey();
            if (!key.startsWith(base + "/" + prefix)) {
                data.addDataFiles(file);
                continue;
            }
            var relative = key.substring(base.length() + 1);
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.requireRelativePath(relative);
            var provider = StorageObjectScope.requireRemoteProvider(head.uri());
            if (provider != org.pangrova.common.enums.StorageType.OSS || head.version() <= 1
                    || relative.substring(prefix.length()).contains("/") || file.getSizeBytes() <= 0
                    || file.getSizeBytes() > (8L << 20) - bytes || indexes.size() >= MAX_BTREE_MEMBERS) {
                throw invalid(ERROR);
            }
            bytes += file.getSizeBytes();
            var uri = head.uri() + "/" + relative;
            var revision = new ExactObjectRevision(provider, head.storageScope(), key, file.getVersionId(),
                    file.getSizeBytes());
            if (!revision.matchesLocation(uri, file.getSizeBytes()) || indexes.putIfAbsent(uri,
                    new ExactReceipt(uri, revision, digest(file.getSha256()))) != null) throw invalid(ERROR);
        }
        return new Source(head, members(head, data.build()), List.copyOf(indexes.values()));
    }

    private static List<ExactReceipt> members(Observed head, LanceDeclarationObservation row) {
        var base = java.net.URI.create(head.uri());
        var prefix = base.getRawPath().substring(1) + "/data/";
        var provider = StorageObjectScope.remoteProvider(head.uri()).orElseThrow();
        var items = new java.util.TreeMap<String, ExactReceipt>();
        for (var file : row.getDataFilesList()) {
            var key = file.getObjectKey();
            if (!key.startsWith(prefix) || !key.substring(prefix.length()).matches("attempt-[a-f0-9]{64}(-[0-9]{3})?\\.lance")
                    || file.getSizeBytes() <= 0 || file.getSizeBytes() > MAX_DATA_BYTES) throw invalid(ERROR);
            var uri = head.uri() + "/data/" + key.substring(prefix.length());
            var version = new ExactObjectRevision(provider, head.storageScope(), key, file.getVersionId(),
                    file.getSizeBytes());
            var digest = SourceAuthorityChecks.copyDigest(file.getSha256().toByteArray(), "Lance data member");
            if (!version.matchesLocation(uri, file.getSizeBytes())
                    || items.putIfAbsent(uri, new ExactReceipt(uri, version, HexFormat.of().formatHex(digest)))
                    != null) throw invalid(ERROR);
        }
        return List.copyOf(items.values());
    }

    private Observed read(ReadLanceDeclarationRequest request, Instant deadline, MetaCallDeadline workflow) {
        return read(request, deadline, workflow, false);
    }

    private Observed read(ReadLanceDeclarationRequest request, Instant deadline, MetaCallDeadline workflow,
            boolean insert) {
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadLanceDeclarationMethod(),
                ReadLanceDeclarationResponse.parser(), MAX_FRAME);
        workflow.limit(deadline);
        var response = MetaClient.unary(channel, method, request, MAX_FRAME, workflow);
        var row = response.getObservation();
        if (row.hasMaintenance() || row.getDataFilesCount() != 0) throw invalid(ERROR);
        return decode(response, request, deadline, workflow, insert);
    }

    private Observed decode(ReadLanceDeclarationResponse response, ReadLanceDeclarationRequest request,
            Instant deadline, MetaCallDeadline workflow) {
        return decode(response, request, deadline, workflow, false);
    }

    private Observed decode(ReadLanceDeclarationResponse response, ReadLanceDeclarationRequest request,
            Instant deadline, MetaCallDeadline workflow, boolean insert) {
        if (response.hasUnavailable()) {
            throw new IllegalStateException("Lance declaration refused "
                    + SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var row = response.getObservation();
        if (!response.hasObservation() || !row.getSelection().equals(request) || row.hasNameBinding() && (!insert || row.hasBlobHead() || row.hasMaintenance() || row.hasCompactionMembers())
                || request.getCompactionCandidate() != row.hasCompactionMembers()
                || request.hasCompactionCandidate() && !request.getCompactionCandidate()
                || request.hasOriginalOssBtreeDdl() != (row.getOriginalOssBtreeDataSha256().size()==32)
                || !request.hasOriginalOssBtreeDdl() && !row.getOriginalOssBtreeDataSha256().isEmpty()
                || (request.hasQualitySelection() ? !row.getOriginalQualityPinSha256().equals(request.getQualitySelection().getPinSha256())
                    : !row.getOriginalQualityPinSha256().isEmpty())
                || row.hasOrdinaryScalarPlan() || row.hasBlobCustodyCounts() || row.hasOriginalSqlBlobRelease() || row.hasOriginalSqlBlobField() || row.hasOriginalBlobVersionAudit() || row.hasProtectedPolicy()
                || row.hasOriginalExtentReceiptFrame() != (request.hasOriginalAppend() && request.getOriginalAppend().hasMember() || request.hasOriginalBlobReader() && request.getOriginalBlobReader().hasMember()
                    || request.hasDatasetOriginal() && request.getDatasetOriginal().hasOriginalBlobRead() && request.getDatasetOriginal().getOriginalBlobRead().hasMember())
                || row.getDeclaration().isEmpty() || row.getDeclaration().size() > MAX_DOCUMENT
                || !row.getDeclarationSha256().equals(ByteString.copyFrom(
                        Sha256Digests.sha256().digest(row.getDeclaration().toByteArray())))
                || row.getGeneration() <= 0 || row.getHeadRevision() <= 0 || row.getVersion() < 0
                || row.getRowCount() < 0 || row.getVersion() == 0 && row.getRowCount() != 0) throw invalid(ERROR);
        SourceAuthorityChecks.copyDigest(row.getSchemaSha256().toByteArray(), "Lance schema");
        var observed = ReadObservationChecks.requireReadCut(route, row.getSelection().getRoute(),
                row.getApplied(), row.getObservedAt(), deadline);
        workflow.limit(ReadObservationChecks.requireExpiry(observed, row.getObservationExpiresAt(), deadline, ERROR));
        var id = row.getTableUuid();
        boolean resolvedRoot=request.hasOriginalBlobReader() && request.getOriginalBlobReader().hasRetainedRoot()
                && request.getOriginalBlobReader().getRetainedRoot() && request.getPhysicalId().isEmpty() && request.getDatasetUri().isEmpty();
        if (id.size() != 16 || row.getPhysicalId().isBlank() || row.getDatasetUri().isBlank()
                || !row.getDatasetUri().endsWith("/" + row.getPhysicalId() + ".lance")
                || !request.getTableUuid().isEmpty() && (!request.getTableUuid().equals(id)
                    || !resolvedRoot && (!request.getPhysicalId().equals(row.getPhysicalId())
                    || !request.getDatasetUri().equals(row.getDatasetUri())))) throw invalid(ERROR);
        var uuid = id.asReadOnlyByteBuffer();
        var storage = SourceAuthorityChecks.copyDigest(row.getExactStorageScopeSha256().toByteArray(), "Lance storage");
        var scope = HexFormat.of().formatHex(storage);
        if (request.getCompactionCandidate()) {
            if (row.hasMaintenance() || row.hasManifest() || row.hasBlobHead() || row.getDataFilesCount() != 0
                    || !row.getCommitFingerprint().isEmpty() || row.getCompactionMembers() <= 0
                    || row.getCompactionMembers() > MAX_MEMBERS || row.getRowCount() <= 0 || row.getVersion() <= 0
                    || row.getGeneration() != 1 || row.getHeadRevision() - 1 != row.getVersion()) throw invalid(ERROR);
            return new Observed(row.getGeneration(), row.getHeadRevision(), row.getVersion(), row.getRowCount(),
                    row.getSchemaSha256(), row.getDeclaration(), new UUID(uuid.getLong(), uuid.getLong()),
                    row.getPhysicalId(), row.getDatasetUri(), scope, digest(row.getHeadPayloadSha256()), Optional.empty());
        }
        if (row.hasBlobHead()) {
            var b=row.getBlobHead();
            if (row.getVersion()<=0 || row.getRowCount()<=0 || row.getHeadRevision()!=row.getVersion()+1
                    || row.getGeneration()!=1 || row.hasManifest() || !row.getCommitFingerprint().isEmpty()
                    || !row.getHeadPayloadSha256().isEmpty() || row.hasMaintenance() || row.getDataFilesCount()!=0
                    || b.getExecutionId().isBlank() || !b.hasOrigin() || !b.hasManifest()
                    || !b.hasBlobFieldId() || b.getBlobFieldId()<0 || b.getMemberCount()<=0 || b.getDataBytes()<=0
                    || b.getMemberCount()>4096L*512 || b.getDataBytes()>(1L<<50)) throw invalid(ERROR);
            String fp = digest(b.getFingerprint());
            var closed=manifest(row.getDatasetUri(),fp,scope,b.getManifest());
            var original=retention(b.getOrigin(),row.getVersion(),fp,row.getDatasetUri(),scope,
                    MetaWireCodec.decodeInstant(row.getObservedAt()),row.getApplied().getIndex());
            var blob=new BlobParent(b.getExecutionId(),fp,closed,original,digest(b.getExtentRootSha256()),
                    digest(b.getExtentRowRootSha256()),b.getMemberCount(),b.getDataBytes(),b.getBlobFieldId(),
                    digest(b.getSemanticSchemaSha256()),digest(b.getNativeMetadataSha256()));
            return new Observed(row.getGeneration(),row.getHeadRevision(),row.getVersion(),row.getRowCount(),
                    row.getSchemaSha256(),row.getDeclaration(),new UUID(uuid.getLong(),uuid.getLong()),row.getPhysicalId(),
                    row.getDatasetUri(),scope,"",Optional.empty(),Optional.of(blob));
        }
        var payload = SourceAuthorityChecks.copyDigest(row.getHeadPayloadSha256().toByteArray(), "Lance head payload");
        if (row.getGeneration() != 1 || row.getHeadRevision() - 1 != row.getVersion()) throw invalid(ERROR);
        return new Observed(row.getGeneration(), row.getHeadRevision(), row.getVersion(), row.getRowCount(),
                row.getSchemaSha256(), row.getDeclaration(), new UUID(uuid.getLong(), uuid.getLong()),
                row.getPhysicalId(), row.getDatasetUri(), scope, HexFormat.of().formatHex(payload), parent(row, scope),
                Optional.empty(), nameBinding(row));
    }
}
