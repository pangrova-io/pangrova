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

/** A distinct admitted borrowed quality child; never reuses a foreground SQL selection. */
final class MetaQualityLanceRead {
    private final MetaProtectedLanceRead host;
    private final MetaCatalogDeploymentProjection projection;
    private final Optional<Path> plugins;
    MetaQualityLanceRead(MetaProtectedLanceRead host,MetaCatalogDeploymentProjection projection,Optional<Path> plugins){
        this.host=host;this.projection=projection;this.plugins=plugins;
    }
    private record Handle(String query,String fingerprint,long version) implements ConnectorTableHandle {}
    record Physical(java.util.Map<String,Integer> fields,List<org.pangrova.protocol.v2.DataSplit> splits) {
        Physical { fields=java.util.Map.copyOf(fields);splits=List.copyOf(splits); }
    }
    private record Pin(ConnectorQueryAuthority owner,org.pangrova.metastore.client.LanceQualityReaderClient.Pin hold,
            LanceDeclarationClient.Observed original,Physical physical,
            org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.ManualSelection selection) implements SelectedTableRead.QualityQueryPin {
        public String queryId(){return owner.queryId();}
    }
    boolean owns(SelectedTableRead s){return s.queryPin().orElse(null) instanceof Pin;}
    private LanceDeclarationClient client(Access a){return a.runtime().sourcePublicationAuthority().lanceDeclarations();}
    Selection select(Access a,QualifiedTableName key,CatalogSnapshot catalog,ConnectorQueryAuthority issuer,OptionalLong version,
            org.pangrova.server.coordinator.governance.CoordinatorQualityQueryRunner.ManualSelection selected) {
        var rule=selected.request();
        if(!selected.child().executionId().equals(issuer.queryId()) || !rule.catalog().equals(key.catalog())
                || !rule.schema().equals(key.schema()) || !rule.table().equals(key.table()))throw denied();
        var parent=MetaQueryOwner.from(a.runtime()).requireOwner(selected.parent(),selected.parent().executionId(),a.deadline());
        var seed=new org.pangrova.metastore.client.LanceQualityReaderClient.Seed(parent,selected.acceptanceSha256(),a.principal(),
                a.revision(),a.tenant(),key.catalog(),key.schema(),key.table(),catalog.incarnationId(),catalog.revision(),rule.tableId(),
                issuer.queryId(),selected.child().fencingToken(),rule.ruleId(),selected.ruleRevision(),
                rule.type()==org.pangrova.governance.api.enums.QualityQueryType.COUNTS
                    ? org.pangrova.metastore.client.LanceQualityReaderClient.Stage.COUNTS
                    : org.pangrova.metastore.client.LanceQualityReaderClient.Stage.SAMPLES,
                Sha256Digests.sha256Hex(rule.expression()),selected.writeCommitFingerprint());
        var hold=client(a).acquireQuality(a.runtime().sourceActor(a.deadline()),seed,a.deadline(),a.workflow());
        var original=read(a,hold,rule.tableId());
        if(version.isPresent() && version.getAsLong()!=original.version())throw denied();
        var source=hold.request().source();
        var deployment=new SourceCatalogDeployment(catalog.name(),catalog.incarnationId(),catalog.revision());
        var role=projection.requireLancePublication(deployment,a.tenant());
        if(!OrdinaryPublicationStorage.declarationScope(role,source.datasetUri()).equals(source.exactStorageScopeSha256()))throw denied();
        Runnable current=()->{
            if(!host.quality(issuer).orElseThrow(MetaQualityLanceRead::denied).equals(selected)
                    || !original.equals(read(a,hold,rule.tableId())))throw denied();
        };
        var physical=physical(a,issuer,hold,original,deployment,current);
        var table=new SourceTableKey(a.tenant(),new SchemaTableName(key.schema(),key.table()));
        var declaration=new SourceTableState(table,source.tableId(),source.datasetUri(),source.generation(),1,0,0,
                original.schema().toByteArray(),original.document().toByteArray());
        var shape=MetaLanceCreation.installed(plugins,format->format.restore(key.catalog(),declaration));
        if(!shape.table().equals(table.table()) || shape.typedColumns().size()!=physical.fields().size())throw denied();
        var seen=new java.util.HashSet<String>();
        var columns=shape.typedColumns().stream().map(c->{
            var id=physical.fields().get(c.name());
            if(!seen.add(c.name()) || id==null || c.fieldId().isPresent()&&c.fieldId().getAsInt()!=id || !switch(c.type()){
                case BOOLEAN,TINYINT,SMALLINT,INTEGER,BIGINT,FLOAT,DOUBLE,VARCHAR,DATE,TIMESTAMP,TIMESTAMP_TZ,DECIMAL->true;default->false;
            })throw denied();
            return new ConnectorTableMetadata.Column(c.name(),c.type(),java.util.OptionalInt.of(id),c.parameterizedType(),c.writeDefault());
        }).toList();
        var metadata=new ConnectorTableMetadata(shape.table(),shape.columns(),columns,shape.properties(),shape.identity());
        var id=new TableIdentity("LANCE",source.tableId(),source.datasetUri(),HexFormat.of().formatHex(original.schema().toByteArray()));
        var schema=new org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity(id,source.tableId(),metadata.typedColumns(),
                org.pangrova.connector.api.enums.FieldIdStability.SELECTED_SOURCE);
        var proof=new SelectedTableRead(a.tenant(),a.principal(),a.revision(),deployment,key,id,original.revision(),original.version(),
                original.parent().orElseThrow().fingerprint(),new MetadataReceipt(original.parent().orElseThrow().manifest().uri(),original.parent().orElseThrow().manifest().revision(),original.parent().orElseThrow().manifest().sha256()),
                Optional.of(new Pin(issuer,hold,original,physical,selected)));
        var binding=new ConnectorReadSelection(new Handle(issuer.queryId(),original.parent().orElseThrow().fingerprint(),original.version()),
                new ConnectorTableReadMetadata(metadata,TableDeclarationEvidence.EXACT),TableStatistics.UNKNOWN,ReadSnapshotState.SNAPSHOT,
                OptionalLong.of(original.version()),"lance-quality-v17:"+hold.sha256(),
                Optional.of(schema),Optional.empty(),Optional.empty());
        current.run();return new Selection(binding,proof);
    }
    private LanceDeclarationClient.Observed read(Access a,org.pangrova.metastore.client.LanceQualityReaderClient.Pin hold,java.util.UUID uuid){
        return client(a).qualityInput(a.runtime().sourceActor(a.deadline()),hold,uuid,a.deadline(),a.workflow());
    }
    Physical require(Access a,SelectedTableRead selected){
        if(!(selected.queryPin().orElse(null) instanceof Pin pin) || !selected.tenant().equals(a.tenant())
                || !selected.principal().equals(a.principal()) || selected.authorizationRevision()!=a.revision()
                || !host.quality(pin.owner()).orElseThrow(MetaQualityLanceRead::denied).equals(pin.selection()))throw denied();
        var catalog=a.catalog(selected.name().catalog()).orElseThrow(MetaQualityLanceRead::denied);
        var o=pin.original();var src=pin.hold().request().source();var nativeHead=o.parent().orElseThrow();
        if(catalog.revision()!=selected.deployment().revision() || !catalog.incarnationId().equals(selected.deployment().incarnation())
                || selected.snapshot()!=o.version() || selected.headRevision()!=o.revision() || !selected.headSha256().equals(nativeHead.fingerprint())
                || !selected.metadata().equals(new MetadataReceipt(nativeHead.manifest().uri(),nativeHead.manifest().revision(),nativeHead.manifest().sha256()))
                || !selected.identity().equals(new TableIdentity("LANCE",src.tableId(),src.datasetUri(),HexFormat.of().formatHex(o.schema().toByteArray())))
                || !o.equals(read(a,pin.hold(),o.uuid())))throw denied();
        return pin.physical();
    }
    org.pangrova.metastore.client.LanceQualityReaderClient.Pin held(Access a,SelectedTableRead selected){
        require(a,selected);return ((Pin)selected.queryPin().orElseThrow()).hold();
    }
    com.google.protobuf.ByteString approve(Access a,SelectedTableRead selected,org.pangrova.protocol.v2.TaskRequest task){
        if(!require(a,selected).splits().equals(task.getSplitsList()))throw denied();
        var pin=(Pin)selected.queryPin().orElseThrow();
        return org.pangrova.metastore.client.LanceQualityTask.approval(pin.hold(),task);
    }
    private Physical physical(Access a,ConnectorQueryAuthority issuer,org.pangrova.metastore.client.LanceQualityReaderClient.Pin hold,
            LanceDeclarationClient.Observed original,SourceCatalogDeployment deployment,Runnable current){
        var role=host.control();var source=hold.request().source();var runtime=a.runtime();
        var descriptor=projection.requireLancePublication(deployment,a.tenant());
        var catalog=org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor);
        var workers=runtime.workerRegistry();var worker=workers.activeWorkerInfos().stream()
                .filter(w->w.workerExecutionIdentity()!=null).sorted(java.util.Comparator.comparing(w->w.workerId())).findFirst().orElseThrow(MetaQualityLanceRead::denied);
        var fence=workers.protectedManifestFence(worker);
        var selectedPin=new org.pangrova.protocol.catalog.LanceQualityPin(a.revision(),original.version(),original.revision(),hold.sha256(),
                original.parent().orElseThrow().fingerprint(),original.parent().orElseThrow().manifest().sha256());
        var name=new LanceDeclarationClient.Name(a.tenant(),a.principal(),a.revision(),source.catalog(),source.deploymentIncarnation(),
                source.deploymentRevision(),source.schema(),source.table());
        var deadline=java.time.Instant.ofEpochMilli(a.deadline().toEpochMilli());
        var query=client(a).qualityPreplanRequest(runtime.sourceActor(deadline),hold,original.uuid(),deadline);
        var enrollment=runtime.readCoordinatorEnrollment(deadline);var settings=runtime.settings();
        try(var cert=java.nio.file.Files.newInputStream(settings.certificateChain());var client=role.clients().get()){
            var leaf=(java.security.cert.X509Certificate)java.security.cert.CertificateFactory.getInstance("X.509").generateCertificate(cert);
            if(!com.google.protobuf.ByteString.copyFrom(Sha256Digests.sha256().digest(leaf.getEncoded())).equals(enrollment.getCertificateSha256()))throw denied();
            var key=org.pangrova.transport.http.tls.PemMutualTls.privateKey(settings.privateKey());
            var body=com.google.protobuf.ByteString.copyFrom(role.store().protectedSqlManifest(descriptor,deployment,a.tenant(),
                    source.datasetUri(),source.exactStorageScopeSha256(),original.parent().orElseThrow().fingerprint(),original.parent().orElseThrow().manifest(),current));
            var origin=org.pangrova.protocol.v2.LanceQualityManifestInput.newBuilder().setOriginalChildId(issuer.queryId())
                    .setOriginalParentAcceptanceSha256(com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(hold.request().acceptance()))).setOriginalQualityPin(selectedPin.bytes()).setManifestDocument(body);
            var checksum=org.pangrova.protocol.v2.Checksum.newBuilder().setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256);
            var q=org.pangrova.protocol.v2.DatasetScanPartitionsRequest.newBuilder().setCatalog(catalog)
                    .setSecurity(org.pangrova.protocol.v2.SecurityContext.newBuilder().setTenantId(a.tenant()).setPrincipal(a.principal()))
                    .setDatasetUri(source.datasetUri()).setVersion(original.version()).setDeadlineEpochMs(deadline.toEpochMilli())
                    .setPageSize(256).setMetadataBudgetBytes(body.size()).setPhysicalSchemaSha256(checksum.setDigest(
                            com.google.protobuf.ByteString.copyFrom(original.schema().toByteArray())))
                    .setRetainedManifest(org.pangrova.protocol.v2.LanceReadObjectReceipt.newBuilder().setRelativePath("_pangrova/prepared/"+original.parent().orElseThrow().fingerprint()+".manifest")
                            .setRevision(org.pangrova.protocol.storage.ObjectRevisionCodec.encode(original.parent().orElseThrow().manifest().revision()))
                            .setContentSha256(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(body))).setQualityManifest(origin);
            var unsigned=q.build();
            var signed=org.pangrova.metastore.client.LanceQualityPreplan.sign(query,fence,unsigned,enrollment.getEnrollmentRevision(),leaf,key);
            var exact=q.setQualityManifest(origin.setCoordinatorApproval(signed)).build();
            var result=org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.qualityManifestPage(client,worker,exact);

            var ids=org.pangrova.protocol.catalog.LanceQualityManifestContract.fields(exact,result);
            if(result.getHasMore() || result.getPartitionsCount()!=result.getTotalPartitions() || !workers.protectedManifestFence(worker).equals(fence))throw denied();
            long rows=0;for(var part:result.getPartitionsList())rows=Math.addExact(rows,part.hasVisibleRows()?part.getVisibleRows():part.getPhysicalRows());
            if(rows!=original.rows())throw denied();
            current.run();
            return new Physical(ids,result.getPartitionsList().stream().map(f->org.pangrova.protocol.catalog.LanceQualityTaskContract.split(catalog,
                    source.catalog()+"."+source.schema()+"."+source.table(),source.tableId(),source.datasetUri(),f)).toList());
        }catch(java.io.IOException|java.security.GeneralSecurityException e){throw new IllegalStateException("Cannot inspect original scalar manifest",e);}
    }
    private static AccessDeniedException denied(){return new AccessDeniedException("Missing verified original Lance quality input");}
}
