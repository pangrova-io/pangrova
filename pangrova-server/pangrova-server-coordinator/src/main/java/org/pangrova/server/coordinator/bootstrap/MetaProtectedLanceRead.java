package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.LanceProtectedRead;
import org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.types.enums.PangrovaType;

import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/** A physical selection scoped to its already accepted SQL. It does not license an ordinary or external split. */
final class MetaProtectedLanceRead {
    private final MetaCatalogDeploymentProjection projection;
    private final Optional<Path> plugins;
    private volatile Function<String,QueryStateMachine> states;
    record Control(OrdinaryPublicationStorage store,java.util.function.Supplier<org.pangrova.coordinator.metadata.NativeDatasetControlClient> clients){}
    private volatile Control control;
    final MetaOrdinaryLanceRead ordinary;
    final MetaQualityLanceRead quality;
    Control control(){if(control==null)throw denied();return control;}
    synchronized void bindManifestControl(OrdinaryPublicationStorage store,java.util.function.Supplier<org.pangrova.coordinator.metadata.NativeDatasetControlClient> clients) {
        if(control!=null)throw new IllegalStateException("Protected manifest control already installed");
        control=new Control(java.util.Objects.requireNonNull(store),java.util.Objects.requireNonNull(clients));
    }

    MetaProtectedLanceRead(MetaCatalogDeploymentProjection projection,Optional<Path> plugins){
        this.projection=java.util.Objects.requireNonNull(projection);this.plugins=plugins;this.ordinary=new MetaOrdinaryLanceRead(this,projection,plugins);this.quality=new MetaQualityLanceRead(this,projection,plugins);
    }
    synchronized void bindQueryStates(Function<String,QueryStateMachine> selected){
        if(states!=null)throw new IllegalStateException("Protected Lance issuer already installed");
        states=java.util.Objects.requireNonNull(selected);
    }
    boolean supports(CatalogDescriptor d){
        return "lance".equals(d.provider()) && MetaCatalogDeploymentProjection.supportsNameListing(d)
                && !d.properties().containsKey("external_read_root") && d.properties().containsKey("warehouse");
    }
    private record Pin(ConnectorQueryAuthority owner,String acceptance,LanceProtectedRead.Selection original) implements SelectedTableRead.QueryPin {
        @Override public String queryId(){return owner.queryId();}
    }
    private record Handle(String query,String fingerprint,long version,boolean supportsStableRowTake) implements ConnectorTableHandle {}
    private record Declaration(ConnectorTableMetadata metadata,boolean stableTake) {}
    record Rules(SelectedTableRead read,Set<String> names,String row,Optional<LanceProtectedRead.BigintOperand> replacement){}
    boolean owns(SelectedTableRead read){return read.queryPin().orElse(null) instanceof Pin;}
    String acceptance(Access access,ConnectorQueryAuthority owner){
        var lookup=states;var state=lookup==null?null:lookup.apply(owner.queryId());
        if(state==null || owner.isClosed() || state.connectorAuthority()!=owner || !state.hasJournalOwnership()
                || !state.isOwnedBy(access.principal()) || !access.tenant().equals(state.getTenantId()))throw denied();
        return state.journalAcceptanceSha256(state.journalEvent(QueryState.QUEUED,()->{throw denied();}));
    }
    Optional<org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.ManualSelection> quality(ConnectorQueryAuthority owner){
        var lookup=states;var child=lookup==null?null:lookup.apply(owner.queryId());
        if(child==null || owner.isClosed() || child.connectorAuthority()!=owner)throw denied();
        return MetaQualityRead.current(child,lookup);
    }
    Selection select(Access access,QualifiedTableName key,OptionalLong version,CatalogSnapshot catalog,ConnectorQueryAuthority issuer){
        if(version.isPresent() && version.getAsLong()<=0)throw denied();
        var manual=quality(issuer);
        if(manual.isPresent())return quality.select(access,key,catalog,issuer,version,manual.orElseThrow());
        var acceptance=acceptance(access,issuer);
        var decision=ordinary.decision(access,key,version.orElse(0),catalog,issuer,acceptance);
        if(decision instanceof org.pangrova.metastore.client.LanceScalarRead.Ordinary plain)
            return ordinary.select(access,key,catalog,issuer,acceptance,plain);
        if(!(decision instanceof org.pangrova.metastore.client.LanceScalarRead.ProtectedRequired restricted))throw denied();
        var role=read(access,key,version.orElse(0),catalog,issuer,acceptance);
        if(!Sha256Digests.sha256Hex(role.policy().canonical()).equals(restricted.policySha256()))throw denied();
        var spec=role.policy().policy();var src=spec.source();
        var originalDeclaration=declaration(key,role);var metadata=originalDeclaration.metadata();var id=new TableIdentity("LANCE",src.tableId(),src.datasetUri(),spec.schemaSha256());
        var pin=new Pin(issuer,acceptance,role);
        var original=new MetadataReceipt(role.manifest().uri(),role.manifest().revision(),role.manifestSha256());
        var proof=new SelectedTableRead(access.tenant(),access.principal(),access.revision(),
                new SourceCatalogDeployment(catalog.name(),catalog.incarnationId(),catalog.revision()),key,id,role.headRevision(),role.version(),
                role.fingerprint(),original,Optional.of(pin));
        var schema=new org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity(id,src.tableId(),metadata.typedColumns(),
                org.pangrova.connector.api.enums.FieldIdStability.SELECTED_SOURCE);
        // Hidden filtering means cardinality is unknown, never the physical row count.
        var binding=new ConnectorReadSelection(new Handle(issuer.queryId(),role.fingerprint(),role.version(),originalDeclaration.stableTake()),
                new ConnectorTableReadMetadata(metadata,TableDeclarationEvidence.EXACT),TableStatistics.UNKNOWN,ReadSnapshotState.SNAPSHOT,
                OptionalLong.of(role.version()),"lance-protected-v17:"+role.fingerprint()+":"+Sha256Digests.sha256Hex(role.policy().canonical()),
                Optional.of(schema),Optional.empty(),Optional.empty());
        access.requireLive();return new Selection(binding,proof);
    }
    Rules require(Access access,SelectedTableRead selected){
        if(!(selected.queryPin().orElse(null) instanceof Pin pin) || !access.principal().equals(selected.principal())
                || !selected.tenant().equals(access.tenant()) || selected.authorizationRevision()!=access.revision()
                || !acceptance(access,pin.owner()).equals(pin.acceptance()))throw denied();
        var catalog=access.catalog(selected.name().catalog()).orElseThrow(MetaProtectedLanceRead::denied);
        if(!catalog.incarnationId().equals(selected.deployment().incarnation()) || catalog.revision()!=selected.deployment().revision())throw denied();
        var r=read(access,selected.name(),selected.snapshot(),catalog,pin.owner(),pin.acceptance());
        if(!r.equals(pin.original()) || !selected.headSha256().equals(r.fingerprint()) || selected.headRevision()!=r.headRevision()
                || !selected.identity().equals(new TableIdentity("LANCE",r.policy().policy().source().tableId(),r.policy().policy().source().datasetUri(),r.policy().policy().schemaSha256()))
                || !selected.metadata().equals(new MetadataReceipt(r.manifest().uri(),r.manifest().revision(),r.manifestSha256())))throw denied();
        var d=declaration(selected.name(),r).metadata();
        var names=d.typedColumns().stream().map(ConnectorTableMetadata.Column::name).collect(Collectors.toUnmodifiableSet());
        var policy=r.policy().policy();
        // Name was restricted to an ASCII SQL identifier; explicitly quote it. The constant is a checked signed BIGINT.
        var row="\""+policy.equals().name()+"\" = "+Long.toString(policy.equals().constant());
        access.requireLive();return new Rules(selected,names,row,policy.mask());
    }
    List<org.pangrova.protocol.v2.DataSplit> splits(Access a,SelectedTableRead selected) {
        var role=control;if(role==null)throw denied();require(a,selected);
        var pin=(Pin)selected.queryPin().orElseThrow();var original=pin.original();var policy=original.policy().policy();
        var source=policy.source();var descriptor=projection.requireLancePublication(selected.deployment(),a.tenant());
        var catalog=org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor);
        var current=(Runnable)()->require(a,selected);var runtime=a.runtime();
        var workers=runtime.workerRegistry();var worker=workers.activeWorkerInfos().stream()
                .filter(w->w.workerExecutionIdentity()!=null).sorted(java.util.Comparator.comparing(w->w.workerId())).findFirst().orElseThrow(MetaProtectedLanceRead::denied);
        var fence=workers.protectedManifestFence(worker);
        var selectedPin=org.pangrova.metastore.client.LanceProtectedTask.pin(original,a.revision());
        var fields=policy.fields().stream().collect(Collectors.toUnmodifiableMap(LanceProtectedRead.Field::name,LanceProtectedRead.Field::id));
        var name=new LanceDeclarationClient.Name(a.tenant(),a.principal(),a.revision(),source.catalog(),source.deploymentIncarnation(),
                source.deploymentRevision(),source.schema(),source.table());
        var deadline=java.time.Instant.ofEpochMilli(a.deadline().toEpochMilli());
        var query=runtime.sourcePublicationAuthority().lanceDeclarations().protectedPreplanRequest(runtime.sourceActor(deadline),name,
                pin.owner().queryId(),pin.acceptance(),original,deadline);
        var enrollment=runtime.readCoordinatorEnrollment(deadline);var settings=runtime.settings();
        try(var cert=java.nio.file.Files.newInputStream(settings.certificateChain());var client=role.clients().get()){
            var leaf=(java.security.cert.X509Certificate)java.security.cert.CertificateFactory.getInstance("X.509").generateCertificate(cert);
            if(!com.google.protobuf.ByteString.copyFrom(Sha256Digests.sha256().digest(leaf.getEncoded())).equals(enrollment.getCertificateSha256()))throw denied();
            var key=org.pangrova.transport.http.tls.PemMutualTls.privateKey(settings.privateKey());
            var body=com.google.protobuf.ByteString.copyFrom(role.store().protectedSqlManifest(descriptor,selected.deployment(),a.tenant(),
                    source.datasetUri(),source.exactStorageScopeSha256(),original.fingerprint(),original.manifest(),current));
            var origin=org.pangrova.protocol.v2.LanceProtectedManifestInput.newBuilder().setOriginalQueryId(pin.owner().queryId())
                    .setOriginalAcceptanceSha256(query.getProtectedSelection().getOriginalAcceptanceSha256()).setOriginalPolicyPin(selectedPin.bytes()).setManifestDocument(body);
            var checksum=org.pangrova.protocol.v2.Checksum.newBuilder().setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256);
            var q=org.pangrova.protocol.v2.DatasetScanPartitionsRequest.newBuilder().setCatalog(catalog)
                    .setSecurity(org.pangrova.protocol.v2.SecurityContext.newBuilder().setTenantId(a.tenant()).setPrincipal(a.principal()))
                    .setDatasetUri(source.datasetUri()).setVersion(original.version()).setDeadlineEpochMs(deadline.toEpochMilli())
                    .setPageSize(256).setMetadataBudgetBytes(body.size()).setPhysicalSchemaSha256(checksum.setDigest(
                            com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(policy.schemaSha256()))))
                    .setRetainedManifest(org.pangrova.protocol.v2.LanceReadObjectReceipt.newBuilder().setRelativePath("_pangrova/prepared/"+original.fingerprint()+".manifest")
                            .setRevision(org.pangrova.protocol.storage.ObjectRevisionCodec.encode(original.manifest().revision()))
                            .setContentSha256(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(body))).setProtectedManifestInput(origin);
            var unsigned=q.build();
            var signed=org.pangrova.metastore.client.LanceProtectedPreplan.sign(query,fence,unsigned,enrollment.getEnrollmentRevision(),leaf,key);
            var exact=q.setProtectedManifestInput(origin.setCoordinatorApproval(signed)).build();
            var result=org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.protectedManifestPage(client,worker,exact);
            var fragments=org.pangrova.protocol.catalog.ProtectedLanceManifestContract.page(exact,result,fields);
            // A stage admits at most its actual 256 splits. A partial roster is not a permit.
            if(result.getHasMore() || fragments.size()!=result.getTotalPartitions() || fragments.isEmpty()
                    || !workers.protectedManifestFence(worker).equals(fence))throw denied();
            current.run();
            return fragments.stream().map(f->org.pangrova.protocol.catalog.ProtectedLanceTaskContract.split(catalog,
                    source.catalog()+"."+source.schema()+"."+source.table(),source.tableId(),source.datasetUri(),f)).toList();
        }catch(java.io.IOException|java.security.GeneralSecurityException e){throw new IllegalStateException("Cannot observe original protected Lance partitions",e);}
    }
    com.google.protobuf.ByteString approval(Access a,SelectedTableRead selected,org.pangrova.protocol.v2.TaskRequest task){
        require(a,selected);var pin=(Pin)selected.queryPin().orElseThrow();
        return org.pangrova.metastore.client.LanceProtectedTask.approval(pin.original(),a.revision(),task);
    }
    private LanceProtectedRead.Selection read(Access access,QualifiedTableName name,long version,CatalogSnapshot catalog,
            ConnectorQueryAuthority owner,String acceptance){
        var descriptor=projection.getCatalogDescriptor(name.catalog()).filter(catalog::matches).filter(this::supports)
                .orElseThrow(MetaProtectedLanceRead::denied);
        projection.requireCurrent(access.tenant(),List.of(catalog));
        if(!access.canAccessSchema(name.catalog(),name.schema()) || !access.canSelectTable(name.catalog(),name.schema(),name.table()))throw denied();
        var runtime=access.runtime();var deadline=access.deadline();
        var n=new LanceDeclarationClient.Name(access.tenant(),access.principal(),access.revision(),name.catalog(),catalog.incarnationId(),catalog.revision(),name.schema(),name.table());
        var out=runtime.sourcePublicationAuthority().lanceDeclarations().protectedSelection(runtime.sourceActor(deadline),n,owner.queryId(),acceptance,
                version,deadline,access.workflow());var src=out.policy().policy().source();
        if(!OrdinaryPublicationStorage.declarationScope(descriptor,src.datasetUri()).equals(src.exactStorageScopeSha256()))throw denied();
        projection.requireCurrent(access.tenant(),List.of(catalog));access.requireLive();return out;
    }
    private Declaration declaration(QualifiedTableName name,LanceProtectedRead.Selection read){
        var policy=read.policy().policy();var src=policy.source();
        var key=new SourceTableKey(src.tenant(),new SchemaTableName(name.schema(),name.table()));
        // Restore only the immutable version-zero *declaration*, never a fabricated positive physical object.
        var original=new SourceTableState(key,src.tableId(),src.datasetUri(),src.generation(),1,0,0,
                HexFormat.of().parseHex(policy.schemaSha256()),read.declaration().toByteArray());
        var shape=MetaLanceCreation.installed(plugins,format->new Declaration(format.restore(name.catalog(),original),
                !policy.originalIsBlob() && format.stableTakeEligible(name.catalog(),original,read.version())));
        var d=shape.metadata();
        if(!d.table().equals(key.table()) || d.typedColumns().size()!=d.typedColumns().stream().map(ConnectorTableMetadata.Column::name).distinct().count())throw denied();
        var physical=policy.fields().stream().collect(Collectors.toUnmodifiableMap(LanceProtectedRead.Field::name,LanceProtectedRead.Field::id));
        if(physical.size()!=d.typedColumns().size())throw denied();
        var columns=d.typedColumns().stream().map(c->{
            var field=physical.get(c.name());if(field==null || c.fieldId().isPresent() && c.fieldId().getAsInt()!=field)throw denied();
            return new ConnectorTableMetadata.Column(c.name(),c.type(),java.util.OptionalInt.of(field),c.parameterizedType(),c.writeDefault());
        }).toList();
        var declared=new ConnectorTableMetadata(d.table(),d.columns(),columns,d.properties(),d.identity());
        requireBigint(declared,policy.equals());policy.mask().ifPresent(m->requireBigint(declared,m));return new Declaration(declared,shape.stableTake());
    }
    private static void requireBigint(ConnectorTableMetadata d,LanceProtectedRead.BigintOperand operand){
        var field=d.typedColumns().stream().filter(c->c.name().equals(operand.name())).findFirst().orElseThrow(MetaProtectedLanceRead::denied);
        if(field.type()!=PangrovaType.BIGINT || field.fieldId().isPresent() && field.fieldId().getAsInt()!=operand.fieldId())throw denied();
    }
    private static AccessDeniedException denied(){return new AccessDeniedException("Missing exact protected Lance SQL selection");}
}
