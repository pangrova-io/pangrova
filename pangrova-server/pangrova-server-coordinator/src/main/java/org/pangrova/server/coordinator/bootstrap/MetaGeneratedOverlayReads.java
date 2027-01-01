package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver.ResolvedRead;
import org.pangrova.coordinator.generation.read.GeneratedValueReadResolver;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver;
import org.pangrova.coordinator.indexing.ddl.GeneratedAnnIndexInputResolver;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate.PublicationRead;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.publication.enums.GenerationSourceCoverage;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver.Overlay;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metastore.client.GeneratedOverlayReader;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.query.api.session.QuerySession;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/** The PUBLIC query actor owns its source and output pins until confirmed terminal drain. */
final class MetaGeneratedOverlayReads implements GeneratedValueReadResolver.Foreground,
        PublishedGenerationBindingResolver.ForegroundGeneratedReads {
    private final CoordinatorMetaCatalogAuthority authority;
    private final Supplier<MetaQueryJournalPublisher> journal;
    private final Supplier<MetaSourceObjects> objects;
    private final CatalogRegistry catalogs;

    MetaGeneratedOverlayReads(CoordinatorMetaCatalogAuthority authority,Supplier<MetaQueryJournalPublisher> journal,
            Supplier<MetaSourceObjects> objects,CatalogRegistry catalogs) {
        this.authority=Objects.requireNonNull(authority); this.journal=Objects.requireNonNull(journal);
        this.objects=Objects.requireNonNull(objects);this.catalogs=Objects.requireNonNull(catalogs);
    }

    private record Read(CoordinatorMetaCatalogAuthority.Access access,DdlOwner owner,String acceptance) {}
    private Read open(String tenant,String principal,String query,Optional<ExecutionAnchor> expected) throws IOException {
        var access=authority.read(tenant,principal);
        var active=access.runtime();
        var anchor=active.currentReadOwner(query,access.deadline(),access.workflow());
        if (expected.isPresent() && !org.pangrova.generation.api.execution.GenerationExecutionOwner.from(anchor)
                .equals(org.pangrova.generation.api.execution.GenerationExecutionOwner.from(expected.orElseThrow()))) throw denied();
        var owner=MetaQueryOwner.from(active).requireOwner(anchor,query,access.deadline());
        var acceptance=journal.get().foregroundGeneratedReadOwner(new SourceIssuerIntentCodec.Owner(tenant,principal),owner,
                access.deadline(),access.workflow());
        access.requireLive();
        return new Read(access,owner,acceptance);
    }

    @Override public Optional<ResolvedRead> resolve(QuerySession actor, QualifiedTableName table,String column,String snapshot,
            List<DataSplit> splits,GeneratedValueReadResolver.FixedSource fixed,WriteDeclarationSnapshot declaration,
            GeneratedColumnSet definitions) {
        try {
            if (!"iceberg".equals(fixed.catalogProvider()) || !table.equals(declaration.table())) throw denied();
            var read=open(actor.tenantId(),actor.userIdentity().principal(),actor.queryId(),Optional.empty());
            var a=read.access();
            var request=new GeneratedOverlayReader.Request(read.owner(),read.acceptance(),a.tenant(),a.principal(),a.revision(),
                    table.catalog(),table.schema(),table.table(),fixed.incarnation(),fixed.catalogRevision(),UUID.fromString(fixed.tableUuid()),
                    Long.parseLong(snapshot),declaration.generatedColumnsSha256(),column);
            var jobs=a.runtime().generationJobs();
            if (!jobs.overlayPublished(request,definitions,a.deadline(),a.workflow())) {a.requireLive(); return Optional.empty();}
            var held=jobs.retainOverlay(request,a.deadline(),a.workflow());
            var overlay=prove(held,read,Optional.of(definitions));
            var manifest=overlay.manifest();
            var dep=GenerationDependencySet.nativeSourceSnapshot(table.toString(),snapshot,fixed.proof().identity());
            var resolved=overlay.template(new PublishedGenerationBindingResolver.GenerationResolutionIntent(a.tenant(),
                    manifest.artifactId(),manifest.artifactType(),manifest.generation(),table.toString(),snapshot,
                    GenerationSourceCoverage.QUERY_SOURCE_SUBSET,Optional.of(dep)),splits);
            if (resolved.definitionSnapshot().filter(v->v.declaration().equals(declaration)).isEmpty()
                    || resolved.rowCount()<=0 || resolved.totalBytes()<=0) throw denied();
            return Optional.of(new ResolvedRead(resolved.binding(),OperatorResourceRequirement.newBuilder()
                    .setFillKeys(resolved.rowCount()).setObjectStoreReadBytes(resolved.totalBytes()).build(),resolved.definitionSnapshot()));
        } catch(IOException failure) {throw new UncheckedIOException("Original generated overlay unavailable",failure);}
    }

    /** Acquire a generated publication using the accepted index DDL, never the producer's permissions. */
    GeneratedAnnIndexInputResolver.Held retainIndexInput(CoordinatorMetaCatalogAuthority.Access access,
            DdlOwner owner, String acceptance, QualifiedTableName table, CatalogDescriptor catalog,
            MetaScalarOriginal original, String target, MetaIndexDeclarations.GeneratedInput admission) {
        var selected = original.selection();
        var metadata = selected.declaration().requireExactDeclaration();
        var definitions = GeneratedColumnMetadataCodec.decode(metadata.properties());
        var declaration = WriteDeclarationSnapshot.capture(table, metadata, definitions.toByteArray(),
                definitions.getDefinitionsCount() != 0);
        var binding = CatalogExecutionBindingFactory.from(catalog);
        var snapshot = original.input().snapshot().snapshotId();
        var request = new GeneratedOverlayReader.Request(owner, acceptance, access.tenant(), access.principal(),
                access.revision(), table.catalog(), table.schema(), table.table(), catalog.incarnationId(),
                catalog.revision(), original.input().uuid(), snapshot, declaration.generatedColumnsSha256(), target);
        var jobs = access.runtime().generationJobs();
        var end = access.deadline();
        var workflow = access.workflow();
        try {
            if (!jobs.overlayPublished(request, definitions, end, workflow)) throw denied();
            var held = jobs.retainOverlay(request, end, workflow);
            var overlay = prove(held, new Read(access, owner, acceptance), Optional.of(definitions));
            var splits = original.sources().values().stream().map(file -> {
                var split = CanonicalConnectorSplit.from(file.split());
                if (split.hasCatalog() && !split.getCatalog().equals(binding)) throw denied();
                return split.toBuilder().setCatalog(binding).build();
            }).toList();
            if (splits.size() != overlay.splits().size()) throw denied();
            var physical = new GenerationDependencySet.NativeSourceIdentity(selected.generatedSourceIdentity(),
                    selected.physicalOwner().orElseThrow().identity());
            var dependency = GenerationDependencySet.nativeSourceSnapshot(table.toString(), Long.toString(snapshot), physical);
            var manifest = overlay.manifest();
            var template = overlay.template(new PublishedGenerationBindingResolver.GenerationResolutionIntent(
                    access.tenant(), manifest.artifactId(), manifest.artifactType(), manifest.generation(),
                    table.toString(), Long.toString(snapshot), GenerationSourceCoverage.COMPLETE_GENERATION,
                    Optional.of(dependency)), splits);
            if (template.definitionSnapshot().filter(v -> v.declaration().equals(declaration)).isEmpty()
                    || template.rowCount() <= 0 || template.totalBytes() <= 0) throw denied();
            var publication = new ResolvedRead(template.binding(), OperatorResourceRequirement.newBuilder()
                    .setFillKeys(template.rowCount()).setObjectStoreReadBytes(template.totalBytes()).build(),
                    template.definitionSnapshot());
            var sizes = new HashMap<String, Long>();
            GeneratedValueGenerationBindingResolver.requireOriginalOutput(access.tenant(), publication, splits,
                    sizes::put, manifest, MetaGenerationJobs.restore(held.original()).job(),
                    ids -> overlay.outputs().stream().filter(o -> ids.contains(o.sourceObjectId())).toList(),
                    admission.readers(), admission.oss());
            if (!sizes.keySet().equals(overlay.splits().keySet())) throw denied();
            access.requireLive();
            return new GeneratedAnnIndexInputResolver.Held(publication, manifest, overlay.dispatch(),
                    binding, admission.measurements());
        } catch (IOException failure) {
            throw new UncheckedIOException("Generated ANN original input unavailable", failure);
        }
    }

    @Override public Overlay held(String tenant,PublishedGenerationBindingResolver.LiveRead owner,PublicationRead target) {
        try {
            var read=open(tenant,owner.principal(),owner.anchor().executionId(),Optional.of(owner.anchor()));
            var a=read.access();
            var selection=new GeneratedOverlayReader.Lookup(read.owner(),read.acceptance(),tenant,owner.principal(),a.revision(),
                    target.artifactId(),target.generation(),target.manifestSha256());
            var held=a.runtime().generationJobs().heldOverlay(selection,a.deadline(),a.workflow());
            var result=prove(held,read,Optional.empty());
            if (!result.manifest().sourceId().equals(target.sourceId())
                    || !result.manifest().sourceSnapshot().equals(target.sourceSnapshot())) throw denied();
            return result;
        } catch(IOException failure){throw new UncheckedIOException("Held generated artifacts unavailable",failure);}
    }

    private Overlay prove(GeneratedOverlayReader.Held held,Read read,Optional<GeneratedColumnSet> definitions) throws IOException {
        var a=read.access();
        var jobs=a.runtime().generationJobs();
        var request=held.request();
        var original=MetaGenerationJobs.restore(held.original());
        var job=original.job();
        if (!request.owner().equals(read.owner()) || !request.principal().equals(a.principal()) || !request.tenant().equals(a.tenant())
                || !held.original().tenant().equals(a.tenant()) || request.authorizationRevision()!=a.revision()
                || !job.sourceId().equals(new QualifiedTableName(request.catalog(),request.schema(),request.table()).toString())
                || !job.sourceSnapshot().equals(Long.toString(request.snapshot()))) throw denied();
        MetaGeneratedBuilds.validatePhysical(catalogs,original,a.principal(),request.tableId(),held.owner(),
                Optional.of(request.incarnation()),request.catalogRevision());
        var bytes=objects.get().read(held.manifest(),held.manifestSha256(),1024*1024,a.workflow(),a::requireLive);
        held.verifyLeaf(bytes,definitions);
        var actual=MetaGenerationReceipts.reader(jobs,held,a.deadline(),a.workflow()).selected();
        var lookup=new GeneratedOverlayReader.Lookup(read.owner(),read.acceptance(),a.tenant(),a.principal(),a.revision(),
                job.artifactId(),job.stagingGeneration(),held.publication().manifest());
        var again=jobs.heldOverlay(lookup,a.deadline(),a.workflow());
        if (!again.equals(held)) throw denied();
        var splits=new HashMap<String,GenerationSplit>();
        for (var page:original.pages()) for(var split:page.splits()) {
            if (splits.putIfAbsent(split.dataObjectId(),split)!=null) throw denied();
        }
        a.requireLive();
        return new Overlay(actual.manifest(),original.dispatch(),splits,actual.outputs());
    }

    private static IllegalStateException denied() {return new IllegalStateException("Generated SELECT lacks its original source and output authority");}
}
