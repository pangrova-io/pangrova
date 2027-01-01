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
import org.pangrova.coordinator.worker.WorkerInfo;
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

/** Ordinary whole-scalar SQL only. Permission is never inferred from absence of a protected read result. */
final class MetaOrdinaryLanceRead {
    private final MetaProtectedLanceRead host;
    private final MetaCatalogDeploymentProjection projection;
    private final Optional<Path> plugins;
    private volatile java.util.function.Supplier<Optional<WorkerInfo>> ossReader;

    synchronized void bindOssReader(java.util.function.Supplier<Optional<WorkerInfo>> reader) {
        if (ossReader != null) throw new IllegalStateException("OSS scalar reader already bound");
        ossReader = java.util.Objects.requireNonNull(reader);
    }

    private WorkerInfo currentOssReader() {
        var reader = ossReader;
        if (reader == null) throw denied();
        return reader.get().orElseThrow(MetaOrdinaryLanceRead::denied);
    }

    MetaOrdinaryLanceRead(MetaProtectedLanceRead host,MetaCatalogDeploymentProjection projection,Optional<Path> plugins){
        this.host=host;this.projection=projection;this.plugins=plugins;
    }
    private record Handle(String query,String fingerprint,long version) implements ConnectorTableHandle {}
    record Physical(java.util.Map<String,Integer> fields,List<org.pangrova.protocol.v2.DataSplit> splits,
            Optional<MetaBtreeSelection> btree) {
        Physical { fields=java.util.Map.copyOf(fields);splits=List.copyOf(splits); }
    }
    private record Pin(ConnectorQueryAuthority owner,String acceptance,org.pangrova.metastore.client.LanceScalarRead.Ordinary original,
            Physical physical) implements SelectedTableRead.QueryPin { public String queryId(){return owner.queryId();} }
    boolean owns(SelectedTableRead s){return s.queryPin().orElse(null) instanceof Pin;}
    org.pangrova.metastore.client.LanceScalarRead.Decision decision(Access a,QualifiedTableName key,long version,CatalogSnapshot catalog,
            ConnectorQueryAuthority issuer,String acceptance){
        if(!a.canAccessSchema(key.catalog(),key.schema()) || !a.canSelectTable(key.catalog(),key.schema(),key.table())
                || !host.acceptance(a,issuer).equals(acceptance) || !key.catalog().equals(catalog.name()))throw denied();
        var descriptor=projection.getCatalogDescriptor(key.catalog()).filter(catalog::matches).filter(host::supports).orElseThrow(MetaOrdinaryLanceRead::denied);
        projection.requireCurrent(a.tenant(),List.of(catalog));
        var n=new LanceDeclarationClient.Name(a.tenant(),a.principal(),a.revision(),key.catalog(),catalog.incarnationId(),catalog.revision(),key.schema(),key.table());
        var r=a.runtime().sourcePublicationAuthority().lanceDeclarations().scalarPlanning(a.runtime().sourceActor(a.deadline()),
                n,issuer.queryId(),acceptance,version,a.deadline(),a.workflow());
        if(r instanceof org.pangrova.metastore.client.LanceScalarRead.Ordinary plain
                && (!OrdinaryPublicationStorage.declarationScope(descriptor,plain.source().datasetUri())
                        .equals(plain.source().exactStorageScopeSha256())
                || plain.nameBinding().isPresent() && !a.canSelectAllTables(key.catalog(),key.schema())))throw denied();
        projection.requireCurrent(a.tenant(),List.of(catalog));a.requireLive();return r;
    }
    Selection select(Access a,QualifiedTableName key,CatalogSnapshot catalog,ConnectorQueryAuthority issuer,String acceptance,
            org.pangrova.metastore.client.LanceScalarRead.Ordinary original) {
        var source=original.source();
        var deployment=new SourceCatalogDeployment(catalog.name(),catalog.incarnationId(),catalog.revision());
        Runnable current=()->{if(!original.equals(decision(a,key,original.version(),catalog,issuer,acceptance)))throw denied();};
        if (!key.catalog().equals(source.catalog()) || !a.tenant().equals(source.tenant())
                || !key.schema().equals(source.schema()) || !key.table().equals(source.table())) throw denied();
        var visible = new SchemaTableName(key.schema(), key.table());
        var originalTable = original.nameBinding().map(binding -> binding.originalTable()).orElse(key.table());
        var table=new SourceTableKey(a.tenant(),new SchemaTableName(key.schema(),originalTable));
        var declaration=new SourceTableState(table,source.tableId(),source.datasetUri(),source.generation(),1,0,0,
                HexFormat.of().parseHex(original.schemaSha256()),original.document().toByteArray());
        var shape=MetaLanceCreation.installed(plugins,format-> {
            if (original.nameBinding().isPresent()) {
                var head = format.project(key.catalog(), declaration, original.version(), original.rows());
                if (!original.nameBinding().orElseThrow().originalPayloadSha256()
                        .equals(Sha256Digests.sha256Hex(head.payload()))) throw denied();
            }
            return format.restore(key.catalog(),declaration);
        });
        var physical=physical(a,issuer,acceptance,original,deployment,current);
        if(!shape.table().equals(table.table()) || shape.typedColumns().size()!=physical.fields().size())throw denied();
        var seen=new java.util.HashSet<String>();
        var columns=shape.typedColumns().stream().map(c->{
            var id=physical.fields().get(c.name());
            if(!seen.add(c.name()) || id==null || c.fieldId().isPresent()&&c.fieldId().getAsInt()!=id || !switch(c.type()){
                case BOOLEAN,TINYINT,SMALLINT,INTEGER,BIGINT,FLOAT,DOUBLE,VARCHAR,DATE,TIMESTAMP,TIMESTAMP_TZ,DECIMAL->true;default->false;
            })throw denied();
            return new ConnectorTableMetadata.Column(c.name(),c.type(),java.util.OptionalInt.of(id),c.parameterizedType(),c.writeDefault());
        }).toList();
        var metadata=new ConnectorTableMetadata(visible,shape.columns(),columns,shape.properties(),shape.identity());
        var id=new TableIdentity("LANCE",source.tableId(),source.datasetUri(),original.schemaSha256());
        var schema=new org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity(id,source.tableId(),metadata.typedColumns(),
                org.pangrova.connector.api.enums.FieldIdStability.SELECTED_SOURCE);
        var proof=new SelectedTableRead(a.tenant(),a.principal(),a.revision(),deployment,key,id,original.headRevision(),original.version(),
                original.fingerprint(),new MetadataReceipt(original.manifest().uri(),original.manifest().revision(),original.manifest().sha256()),
                Optional.of(new Pin(issuer,acceptance,original,physical)));
        var binding=new ConnectorReadSelection(new Handle(issuer.queryId(),original.fingerprint(),original.version()),
                new ConnectorTableReadMetadata(metadata,TableDeclarationEvidence.EXACT),TableStatistics.UNKNOWN,ReadSnapshotState.SNAPSHOT,
                OptionalLong.of(original.version()),"lance-ordinary-scalar-v17:"+original.fragmentPin(a.revision()).ownerSource(),
                Optional.of(schema),Optional.empty(),Optional.empty());
        current.run();return new Selection(binding,proof);
    }
    Physical require(Access a,SelectedTableRead selected){
        if(!(selected.queryPin().orElse(null) instanceof Pin pin) || !selected.tenant().equals(a.tenant())
                || !selected.principal().equals(a.principal()) || selected.authorizationRevision()!=a.revision())throw denied();
        var catalog=a.catalog(selected.name().catalog()).orElseThrow(MetaOrdinaryLanceRead::denied);
        var o=pin.original();var src=o.source();
        if(catalog.revision()!=selected.deployment().revision() || !catalog.incarnationId().equals(selected.deployment().incarnation())
                || selected.snapshot()!=o.version() || selected.headRevision()!=o.headRevision() || !selected.headSha256().equals(o.fingerprint())
                || !selected.metadata().equals(new MetadataReceipt(o.manifest().uri(),o.manifest().revision(),o.manifest().sha256()))
                || !selected.identity().equals(new TableIdentity("LANCE",src.tableId(),src.datasetUri(),o.schemaSha256()))
                || !o.equals(decision(a,selected.name(),selected.snapshot(),catalog,pin.owner(),pin.acceptance())))throw denied();
        return pin.physical();
    }
    com.google.protobuf.ByteString approve(Access a,SelectedTableRead selected,org.pangrova.protocol.v2.TaskRequest task,
            List<org.pangrova.protocol.v2.DataSplit> originalSplits){
        var physical=require(a,selected);
        if (!physical.splits().equals(originalSplits)) throw denied();
        if (physical.btree().isPresent()) {
            physical.btree().orElseThrow().requireIssued(task);
        } else if (!physical.splits().equals(task.getSplitsList())) throw denied();
        var names=org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.requirePlan(task.getSubstraitPlan(),
                selected.name().catalog()+"."+selected.name().schema()+"."+selected.name().table());
        if(!physical.fields().keySet().containsAll(names) || names.stream().anyMatch(n->n.startsWith("$")))throw denied();
        var pin=(Pin)selected.queryPin().orElseThrow();return org.pangrova.metastore.client.LanceScalarTask.approval(pin.original(),a.revision(),task);
    }
    private Physical physical(Access a,ConnectorQueryAuthority issuer,String acceptance,org.pangrova.metastore.client.LanceScalarRead.Ordinary original,
            SourceCatalogDeployment deployment,Runnable current){
        var role=host.control();var source=original.source();var runtime=a.runtime();
        var descriptor=projection.requireLancePublication(deployment,a.tenant());
        var catalog=org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor);
        var workers=runtime.workerRegistry();
        var worker=original.btree().isPresent() ? currentOssReader() : workers.activeWorkerInfos().stream()
                .filter(w->w.workerExecutionIdentity()!=null).sorted(java.util.Comparator.comparing(w->w.workerId())).findFirst().orElseThrow(MetaOrdinaryLanceRead::denied);
        var fence=workers.protectedManifestFence(worker);
        var selectedPin=original.fragmentPin(a.revision());
        var name=new LanceDeclarationClient.Name(a.tenant(),a.principal(),a.revision(),source.catalog(),source.deploymentIncarnation(),
                source.deploymentRevision(),source.schema(),source.table());
        var deadline=java.time.Instant.ofEpochMilli(a.deadline().toEpochMilli());
        var query=runtime.sourcePublicationAuthority().lanceDeclarations().scalarPreplanRequest(runtime.sourceActor(deadline),name,
                issuer.queryId(),acceptance,original,deadline);
        var enrollment=runtime.readCoordinatorEnrollment(deadline);var settings=runtime.settings();
        try(var cert=java.nio.file.Files.newInputStream(settings.certificateChain());var client=role.clients().get()){
            var leaf=(java.security.cert.X509Certificate)java.security.cert.CertificateFactory.getInstance("X.509").generateCertificate(cert);
            if(!com.google.protobuf.ByteString.copyFrom(Sha256Digests.sha256().digest(leaf.getEncoded())).equals(enrollment.getCertificateSha256()))throw denied();
            var key=org.pangrova.transport.http.tls.PemMutualTls.privateKey(settings.privateKey());
            var body=com.google.protobuf.ByteString.copyFrom(role.store().protectedSqlManifest(descriptor,deployment,a.tenant(),
                    source.datasetUri(),source.exactStorageScopeSha256(),original.fingerprint(),original.manifest(),current));
            var origin=org.pangrova.protocol.v2.LanceScalarManifestInput.newBuilder().setOriginalQueryId(issuer.queryId())
                    .setOriginalAcceptanceSha256(query.getOrdinaryScalarSelection().getOriginalAcceptanceSha256()).setOriginalScalarPin(selectedPin.bytes()).setManifestDocument(body);
            var checksum=org.pangrova.protocol.v2.Checksum.newBuilder().setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256);
            var q=org.pangrova.protocol.v2.DatasetScanPartitionsRequest.newBuilder().setCatalog(catalog)
                    .setSecurity(org.pangrova.protocol.v2.SecurityContext.newBuilder().setTenantId(a.tenant()).setPrincipal(a.principal()))
                    .setDatasetUri(source.datasetUri()).setVersion(original.version()).setDeadlineEpochMs(deadline.toEpochMilli())
                    .setPageSize(256).setMetadataBudgetBytes(body.size()).setPhysicalSchemaSha256(checksum.setDigest(
                            com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(original.schemaSha256()))))
                    .setRetainedManifest(org.pangrova.protocol.v2.LanceReadObjectReceipt.newBuilder().setRelativePath("_pangrova/prepared/"+original.fingerprint()+".manifest")
                            .setRevision(org.pangrova.protocol.storage.ObjectRevisionCodec.encode(original.manifest().revision()))
                            .setContentSha256(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(body))).setOrdinaryScalarManifest(origin);
            var unsigned=q.build();
            var signed=org.pangrova.metastore.client.LanceScalarPreplan.sign(query,fence,unsigned,enrollment.getEnrollmentRevision(),leaf,key);
            var exact=q.setOrdinaryScalarManifest(origin.setCoordinatorApproval(signed)).build();
            var result=org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.ordinaryScalarManifestPage(client,worker,exact);

            var ids=org.pangrova.protocol.catalog.LanceScalarManifestContract.fields(exact,result);
            if(result.getHasMore() || result.getPartitionsCount()!=result.getTotalPartitions() || !workers.protectedManifestFence(worker).equals(fence))throw denied();
            long rows=0;for(var part:result.getPartitionsList())rows=Math.addExact(rows,part.hasVisibleRows()?part.getVisibleRows():part.getPhysicalRows());
            if(rows!=original.rows())throw denied();
            current.run();
            if (original.btree().isPresent()) {
                var index = original.btree().orElseThrow();
                var stillCurrent = currentOssReader();
                if (!worker.workerId().equals(stillCurrent.workerId())
                        || !worker.workerExecutionIdentity().equals(stillCurrent.workerExecutionIdentity())
                        || !Integer.valueOf(index.fieldId()).equals(ids.get("id"))) throw denied();
                var btree = new MetaBtreeSelection(issuer, descriptor, original, index, plugins, result);
                return new Physical(ids, btree.partitions(), Optional.of(btree));
            }
            return new Physical(ids,result.getPartitionsList().stream().map(f->org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.split(catalog,
                    source.catalog()+"."+source.schema()+"."+source.table(),source.tableId(),source.datasetUri(),f)).toList(), Optional.empty());
        }catch(java.io.IOException|java.security.GeneralSecurityException e){throw new IllegalStateException("Cannot inspect original scalar manifest",e);}
    }
    private static AccessDeniedException denied(){return new AccessDeniedException("Missing verified ordinary scalar SQL selection");}
}
