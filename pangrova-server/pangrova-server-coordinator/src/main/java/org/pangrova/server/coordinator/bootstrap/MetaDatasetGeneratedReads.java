package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.coordinator.generation.read.DurableGeneratedReads;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver.ResolvedRead;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.generation.publication.enums.GenerationSourceCoverage;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metastore.client.GeneratedDatasetReader;
import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorResourceRequirement;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiConsumer;

/** A temporary planner can reopen only publications already held by this particular Dataset version. */
final class MetaDatasetGeneratedReads implements TrainingDatasetStatementService.GeneratedInputs {
    private final MetaTrainingDatasets datasets;
    private final CatalogRegistry catalogs;
    private final Optional<Enrollment> readers;
    private final Optional<IcebergOssGeneratedSourceQualification> originalOss;

    MetaDatasetGeneratedReads(MetaTrainingDatasets datasets,CatalogRegistry catalogs,Optional<Enrollment> readers,
            Optional<IcebergOssGeneratedSourceQualification> originalOss) {
        this.datasets=Objects.requireNonNull(datasets);this.catalogs=Objects.requireNonNull(catalogs);
        this.readers=Objects.requireNonNull(readers);this.originalOss=Objects.requireNonNull(originalOss);
    }
    @Override public DurableGeneratedReads open(Key dataset,String originalPrincipal) {
        return new Scoped(dataset,originalPrincipal);
    }

    private record Proof(ResolvedRead read,GeneratedDatasetReader.Held held,MetaGenerationJobs.Original original,
            MetaGenerationJobs.Published nativeResult,List<DataSplit> splits) {}
    private final class Scoped implements DurableGeneratedReads {
        private final Key dataset;
        private final String principal;
        private final Map<ResolvedRead,Proof> proofs=new HashMap<>();
        Scoped(Key dataset,String principal){this.dataset=Objects.requireNonNull(dataset);this.principal=Objects.requireNonNull(principal);}

        @Override public Optional<ResolvedRead> prepareDurableTemplate(String tenant,String source,String target,String snapshot,
                List<DataSplit> splits,ConnectorReadSelection selected) {
            if(!dataset.id().tenantId().equals(tenant) || splits.isEmpty() || !splits.get(0).hasCatalog())throw denied();
            var gate=datasets.operation();
            var version=gate.require(dataset);
            if(!principal.equals(version.row().principal()))throw denied();
            var member=version.row().holds().stream().filter(h->h.source().equals(source)).findFirst().orElseThrow();
            var ice=member.iceberg().orElseThrow();
            var binding=splits.get(0).getCatalog();
            if(!Long.toString(ice.snapshot()).equals(snapshot) || selected.snapshotId().orElseThrow()!=ice.snapshot()
                    || !Sha256Digests.matchesSha256(selected.sourceIdentity().getBytes(StandardCharsets.UTF_8),hex(ice.read()))
                    || !Sha256Digests.matchesSha256(binding.toByteArray(),hex(ice.catalog()))
                    || splits.stream().anyMatch(s->!s.hasCatalog() || !s.getCatalog().equals(binding)
                        || !s.getSourceId().equals(source) || !s.getSourceSnapshot().equals(snapshot)))throw denied();
            var actual=selected.declaration().requireExactDeclaration();
            var table=new QualifiedTableName(binding.getCatalogName(),actual.table().schema(),actual.table().table());
            var definitions=GeneratedColumnMetadataCodec.decode(actual.properties());
            var declaration=WriteDeclarationSnapshot.capture(table,actual,definitions.toByteArray(),definitions.getDefinitionsCount()!=0);
            if (!declaration.generatedColumnsSha256().equals(hex(ice.declaration())) || !table.toString().equals(source))throw denied();
            var deployment=RetainedCatalogDeployment.open(catalogs,table.catalog(),tenant).requireExpected(hex(ice.catalog()));
            if(!deployment.descriptor().incarnationId().equals(ice.incarnation()) || deployment.descriptor().revision()!=ice.catalogRevision())throw denied();
            var jobs=gate.runtime().generationJobs();
            var request=new GeneratedDatasetReader.Request(gate.runtime().sourceActor(gate.deadline()),version,member,target);
            try {
                var held=jobs.heldDataset(request,gate.deadline(),gate.workflow());
                var sealed=held.publication();var original=MetaGenerationJobs.restore(sealed.original());
                if(!original.job().sourceId().equals(source) || !original.job().sourceSnapshot().equals(snapshot))throw denied();
                MetaGeneratedBuilds.validatePhysical(catalogs,original,principal,ice.table(),sealed.owner(),Optional.of(ice.incarnation()),ice.catalogRevision(),Optional.of(ice.owner()));
                var bytes=datasets.generatedObjects().read(sealed.manifest(),sealed.manifestSha256(),1024*1024,gate.workflow(),()->{
                    if(!gate.require(dataset).equals(version))throw denied();
                });
                held.verifyManifest(bytes,definitions);
                var actualNative=MetaGenerationReceipts.dataset(jobs,held,gate.deadline(),gate.workflow()).selected();
                var originals=new HashMap<String,GenerationSplit>();
                for(var page:original.pages()) for(var split:page.splits())if(originals.putIfAbsent(split.dataObjectId(),split)!=null)throw denied();
                if(splits.size()!=originals.size() || !originals.keySet().equals(splits.stream().map(DataSplit::getDataObjectId).collect(java.util.stream.Collectors.toSet())))throw denied();
                var overlay=new PublishedGenerationBindingResolver.Overlay(actualNative.manifest(),original.dispatch(),originals,actualNative.outputs());
                var dependency=GenerationDependencySet.nativeSourceSnapshot(source,snapshot,
                        new GenerationDependencySet.NativeSourceIdentity(selected.sourceIdentity(),selected.physicalOwner().orElseThrow().identity()));
                var m=actualNative.manifest();var template=overlay.template(new PublishedGenerationBindingResolver.GenerationResolutionIntent(
                        tenant,m.artifactId(),m.artifactType(),m.generation(),source,snapshot,GenerationSourceCoverage.COMPLETE_GENERATION,Optional.of(dependency)),splits);
                if(template.definitionSnapshot().filter(v->v.declaration().equals(declaration)).isEmpty() || template.rowCount()<=0 || template.totalBytes()<=0
                        || !jobs.heldDataset(request,gate.deadline(),gate.workflow()).equals(held))throw denied();
                var read=new ResolvedRead(template.binding(),OperatorResourceRequirement.newBuilder().setFillKeys(template.rowCount())
                        .setObjectStoreReadBytes(template.totalBytes()).build(),template.definitionSnapshot());
                if(proofs.putIfAbsent(read,new Proof(read,held,original,actualNative,List.copyOf(splits)))!=null)throw denied();
                return Optional.of(read);
            }catch(IOException io){throw new UncheckedIOException("Dataset generated publication unavailable",io);}
        }
        @Override public void requireDurableOutput(String tenant,ResolvedRead read,List<DataSplit> splits,BiConsumer<String,Long> sizes) {
            var p=proofs.remove(read);
            if(p==null || !p.splits().equals(splits) || !tenant.equals(dataset.id().tenantId()))throw denied();
            var gate=datasets.operation();
            if(!gate.require(dataset).equals(p.held().request().version()))throw denied();
            GeneratedValueGenerationBindingResolver.requireOriginalOutput(tenant,read,splits,sizes,p.nativeResult().manifest(),p.original().job(),
                    selected->p.nativeResult().outputs().stream().filter(o->selected.contains(o.sourceObjectId())).toList(),readers,originalOss);
            try {
                if(!gate.runtime().generationJobs().heldDataset(p.held().request(),gate.deadline(),gate.workflow()).equals(p.held()))throw denied();
            }catch(IOException io){throw new UncheckedIOException("Original Dataset source holder is unavailable",io);}
        }
        @Override public boolean supportsOriginalIcebergOssWorker(WorkerInfo worker) {
            return worker!=null && worker.workerExecutionIdentity()!=null && originalOss.filter(r->r.matches(worker.workerId(),worker.capabilityInventory().toByteArray())).isPresent();
        }
        @Override public boolean supportsDurableWorker(String tenant,List<OperatorBinding> bindings,WorkerInfo worker,long max) {
            return tenant.equals(dataset.id().tenantId()) && GeneratedValueGenerationBindingResolver.supportsDurableWorker(readers,tenant,bindings,worker,max);
        }
    }
    private static String hex(com.google.protobuf.ByteString value){return HexFormat.of().formatHex(value.toByteArray());}
    private static IllegalStateException denied(){return new IllegalStateException("Dataset lacks its original source and Native generated publication");}
}
