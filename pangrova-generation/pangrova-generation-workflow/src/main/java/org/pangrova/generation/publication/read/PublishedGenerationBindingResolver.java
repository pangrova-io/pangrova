package org.pangrova.generation.publication.read;

import org.pangrova.generation.codec.format.GeneratedAnnReportEvidence;
import org.pangrova.generation.codec.source.GenerationSourceSplitValidator;

import org.pangrova.generation.publication.enums.GenerationSourceCoverage;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.generation.api.output.GenerationOutputFormat;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate.PublicationRead;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PublishedInput;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.DefinitionSnapshot;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import java.util.Set;

import static org.pangrova.common.validation.Preconditions.requireText;

/**
 * Resolves immutable artifact metadata on the Coordinator control plane.
 *
 * <p>The query-level resolution deliberately excludes physical objects. Those
 * are loaded for the assigned sources of a dispatch window. Each task receives
 * its own source objects and the publication's shared generation outputs.</p>
 */
public final class PublishedGenerationBindingResolver {

    private final GenerationJobStore store;
    private final ForegroundGeneratedReads foreground;
    private ForegroundNativeIndexReads nativeIndexes;

    /** Only the actual, independently enrolled query Reader may bind a published physical index. */
    public interface ForegroundNativeIndexReads {
        Optional<NativeIndexWindow> open(String tenant,LiveRead owner,String source,String snapshot,String artifact,String generation);
    }

    public synchronized void installNativeIndexReader(ForegroundNativeIndexReads reads) {
        if (foreground==null || nativeIndexes!=null) throw new IllegalStateException("Different Native index authority already installed");
        nativeIndexes=Objects.requireNonNull(reads);
    }

    public record NativeIndexWindow(GenerationManifest manifest,GenerationDispatchSpec dispatch,
            Map<String,GenerationSplit> splits,List<GenerationOutput> outputs) {
        public NativeIndexWindow {
            splits=Map.copyOf(splits);outputs=List.copyOf(outputs);
            if (!isIndex(manifest.artifactType()) || splits.isEmpty()
                    || (manifest.dependencySet().nativeSourceIdentity(manifest.sourceId(),manifest.sourceSnapshot()).isEmpty()
                            && (!GenerationOutputTypeIds.VECTOR_INDEX.equals(manifest.artifactType())
                                    || !requiresQualifiedGeneratedVectorInput(manifest)))
                    || !manifest.jobId().equals(dispatch.jobId()) || !manifest.tenantId().equals(dispatch.tenantId())
                    || outputs.size()!=manifest.objectCount()) throw new IllegalArgumentException("Invalid physical Native index original");
        }
        private boolean covers(List<DataSplit> selected){
            if(selected.isEmpty() || selected.stream().anyMatch(s->!s.getSourceId().equals(manifest.sourceId())
                || !s.getSourceSnapshot().equals(manifest.sourceSnapshot()))) return false;
            selected.forEach(GenerationSourceSplitValidator::validateSplit);
            var ids=splitIdentities(selected);if(ids.isEmpty())return false;
            var members=new HashMap<String,GenerationSplit>();
            for(var id:ids.orElseThrow().keySet())if(splits.containsKey(id))members.put(id,splits.get(id));
            return matchesSourceRanges(members,ids.orElseThrow());
        }
        public ArtifactBinding originalBinding(){return template().binding();}
        private ResolvedTemplate template(){
            var t=loadWriteTemplate(dispatch);PublishedGenerationBindingValidator.validateWriteTemplate(manifest,t);
            return new ResolvedTemplate(bindingTemplate(manifest,t),manifest.rowCount(),manifest.totalBytes(),dispatch.authorizationScope().definitionSnapshot());
        }
    }
    public Optional<ResolvedTemplate> resolvePhysicalIndex(GenerationResolutionIntent intent,List<DataSplit> splits,Optional<LiveRead> reader){
        if(foreground==null)return resolveTemplate(intent,splits);
        if(nativeIndexes==null||reader.isEmpty()||!isIndex(intent.artifactType()))return Optional.empty();
        var original=nativeIndexes.open(intent.tenantId(),reader.orElseThrow(),intent.sourceId(),intent.sourceSnapshot(),intent.artifactId(),intent.generation());
        if(original.isEmpty())return Optional.empty();
        var v=original.orElseThrow();PublishedGenerationBindingValidator.validateManifest(intent,v.manifest());
        if(requiresQualifiedGeneratedVectorInput(v.manifest())
                || !intent.expectedDependencies().filter(v.manifest().dependencySet()::equals).isPresent()||!v.covers(splits)
                || intent.coverage()==GenerationSourceCoverage.COMPLETE_GENERATION && v.splits().size()!=splits.size())return Optional.empty();
        return Optional.of(v.template());
    }


    /** A read of an existing SELECT's pair of durable holds; it conveys no build or Index capability. */
    @FunctionalInterface
    public interface ForegroundGeneratedReads {
        Overlay held(String tenant,LiveRead owner,PublicationRead read);
    }

    public static PublishedGenerationBindingResolver foreground(ForegroundGeneratedReads reads) {
        return new PublishedGenerationBindingResolver(reads);
    }

    private PublishedGenerationBindingResolver(ForegroundGeneratedReads reads) {
        this.store=null;
        this.foreground=Objects.requireNonNull(reads);
    }

    public record Overlay(GenerationManifest manifest,GenerationDispatchSpec dispatch,
            Map<String,GenerationSplit> splits,List<GenerationOutput> outputs) {
        public Overlay {
            splits=Map.copyOf(splits);outputs=List.copyOf(outputs);
            if (!GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(manifest.artifactType())
                    || !manifest.jobId().equals(dispatch.jobId()) || !manifest.tenantId().equals(dispatch.tenantId())
                    || outputs.size()!=manifest.objectCount()) throw new IllegalArgumentException("Invalid held Native overlay");
        }

        public ResolvedTemplate template(GenerationResolutionIntent intent,List<DataSplit> requested) {
            PublishedGenerationBindingValidator.validateManifest(intent,manifest);
            var expected=intent.expectedDependencies().orElseThrow();
            if (!manifest.dependencySet().equals(expected) || requested.isEmpty()
                    || requested.stream().anyMatch(split->!split.getSourceId().equals(intent.sourceId())
                        || !split.getSourceSnapshot().equals(intent.sourceSnapshot()))) throw invalidOverlay();
            requested.forEach(GenerationSourceSplitValidator::validateSplit);
            var ids=splitIdentities(requested).orElseThrow(Overlay::invalidOverlay);
            // Compare before projecting a dispatch window. A valid subset cannot establish a full build.
            if (intent.coverage() == GenerationSourceCoverage.COMPLETE_GENERATION
                    && !splits.keySet().equals(ids.keySet())) throw invalidOverlay();
            var original=new HashMap<String,GenerationSplit>();
            ids.keySet().forEach(id->{if(splits.containsKey(id)) original.put(id,splits.get(id));});
            if (!matchesSourceRanges(original,ids)) throw invalidOverlay();
            var template=loadWriteTemplate(dispatch);
            PublishedGenerationBindingValidator.validateWriteTemplate(manifest,template);
            return new ResolvedTemplate(bindingTemplate(manifest,template),manifest.rowCount(),manifest.totalBytes(),
                    dispatch.authorizationScope().definitionSnapshot());
        }

        private static IllegalStateException invalidOverlay(){return new IllegalStateException("Generated read does not match held Native coverage");}
    }


    public PublishedGenerationBindingResolver(GenerationJobStore store) {
        this.store = Objects.requireNonNull(store, "store must not be null");
        this.foreground=null;
    }

    /** Binds model measurement and raw source authorization to the current reader of each retained window. */
    @FunctionalInterface
    public interface GeneratedAnnReadCheck {
        void require(String principal, GenerationManifest index, GenerationDispatchSpec indexDispatch,
                GenerationDispatchSpec inputDispatch, String catalogDeployment);
    }

    private volatile GeneratedAnnReadCheck generatedAnnModels;

    /** Startup installs the same independent model proof used by the original generated ANN build. */
    public synchronized void installGeneratedAnnRead(GeneratedAnnReadCheck models) {
        if (generatedAnnModels != null) throw new IllegalStateException("Generated ANN read is already configured");
        generatedAnnModels = Objects.requireNonNull(models);
    }

    /** Exact scope issued by query scheduling, never a session property or SQL hint. */
    public record LiveRead(ExecutionAnchor anchor, String principal) {
        public LiveRead {
            Objects.requireNonNull(anchor);
            requireText(principal, "principal");
        }
    }

    /** Selects a generated overlay index only when it still has its measured original publication and owners. */
    public Optional<ResolvedTemplate> resolveGeneratedAnn(GenerationResolutionIntent intent, List<DataSplit> splits,
            LiveRead reader, org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity source,
            String column) {
        if (generatedAnnModels == null || !"VECTOR_INDEX".equals(intent.artifactType())) return Optional.empty();
        if (foreground == null) return resolveTemplate(intent, splits, Optional.of(reader), source, column);
        if (nativeIndexes == null || splits.isEmpty()) return Optional.empty();
        var selected = nativeIndexes.open(intent.tenantId(), reader, intent.sourceId(), intent.sourceSnapshot(),
                intent.artifactId(), intent.generation());
        if (selected.isEmpty()) return Optional.empty();
        var index = selected.orElseThrow();
        var manifest = index.manifest();
        PublishedGenerationBindingValidator.validateManifest(intent, manifest);
        var identity = manifest.dependencySet().nativeGeneratedVectorIdentity(intent.sourceId(), intent.sourceSnapshot());
        if (identity.isEmpty() || !identity.orElseThrow().source().equals(source)
                || !identity.orElseThrow().publication().targetColumn().equals(column)
                || intent.expectedDependencies().filter(d -> !d.equals(manifest.dependencySet())).isPresent()
                || !index.covers(splits)
                || intent.coverage() == GenerationSourceCoverage.COMPLETE_GENERATION
                        && index.splits().size() != splits.size()) return Optional.empty();
        forEachGeneratedAnnWindow(index, reader, List.of(splits), ignored -> {});
        return Optional.of(index.template());
    }

    /**
     * Resolves an object-free binding for any published immutable artifact.
     * Feature planners attach the returned generic binding to their own exact
     * capability; this layer has no vector/search/generated-value branching.
     */
    public Optional<ResolvedTemplate> resolveTemplate(
            GenerationResolutionIntent intent, List<DataSplit> splits) {
        return resolveTemplate(intent, splits, Optional.empty(), null, null);
    }

    private Optional<ResolvedTemplate> resolveTemplate(GenerationResolutionIntent intent, List<DataSplit> splits,
            Optional<LiveRead> reader,
            org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity source, String column) {
        if (store==null) throw new IllegalStateException("Foreground publication reads need an accepted SELECT");
        Objects.requireNonNull(intent, "intent must not be null");
        splits.forEach(GenerationSourceSplitValidator::validateSplit);
        if (splits.isEmpty() || splits.stream().anyMatch(split ->
                !split.getSourceId().equals(intent.sourceId())
                        || !split.getSourceSnapshot().equals(intent.sourceSnapshot()))) {
            return Optional.empty();
        }
        Optional<Map<String, String>> splitIdentities = splitIdentities(splits);
        if (splitIdentities.isEmpty()) {
            return Optional.empty();
        }
        GenerationManifest manifest = store.findPublishedGeneration(
                intent.tenantId(), intent.artifactId(),
                intent.generation(), intent.sourceSnapshot())
                .orElse(null);
        if (manifest == null) {
            return Optional.empty();
        }
        PublishedGenerationBindingValidator.validateManifest(intent, manifest);
        // Optional consumers must establish their exact selected dependency
        // before interpreting a historical artifact's format or loading ranges.
        if (intent.expectedDependencies().filter(expected -> !expected.equals(manifest.dependencySet())).isPresent()) {
            return Optional.empty();
        }
        var generated = manifest.dependencySet().nativeGeneratedVectorIdentity(manifest.sourceId(),
                manifest.sourceSnapshot());
        if (generated.isPresent()) {
            if (reader.isEmpty() || !generated.orElseThrow().source().equals(source)
                    || !generated.orElseThrow().publication().targetColumn().equals(column)) {
                return Optional.empty();
            }
        } else if (reader.isPresent()) {
            return Optional.empty();
        }
        GenerationOutputFormat contract = PublishedGenerationBindingValidator.requireFormatContract(
                manifest.formatId(), manifest.artifactType());
        long publishedSourceRoles = contract.sourceMapRoles().values().stream()
                .filter(role -> role.scope() == GenerationOutputScope.SOURCE_OBJECT)
                .count();
        long expectedObjects = Math.addExact(
                Math.multiplyExact((long) splitIdentities.orElseThrow().size(),
                        publishedSourceRoles),
                contract.generationFinalizeRoles().size());
        if (!matchesCoverage(intent.coverage(), manifest.objectCount(), expectedObjects)
                || !matchesPublishedSourceRanges(manifest, splitIdentities.orElseThrow(), reader.isPresent())) {
            return Optional.empty();
        }
        if (reader.isPresent()) {
            // The query template contains no physical outputs. Verify every original
            // bounded transaction without retaining a query-wide output roster here.
            forEachGeneratedAnnWindow(manifest, reader.orElseThrow(),
                    queryWindowSplits(manifest.sourceId(), List.of(splits)), ignored -> {});
        }
        var dispatch = store.findDispatchSpec(manifest.tenantId(), manifest.jobId()).orElseThrow(() ->
                new IllegalStateException("published artifact has no immutable dispatch specification"));
        ArtifactWriteBinding writeTemplate = loadWriteTemplate(dispatch);
        PublishedGenerationBindingValidator.validateWriteTemplate(manifest, writeTemplate);
        return Optional.of(new ResolvedTemplate(bindingTemplate(manifest, writeTemplate),
                manifest.rowCount(), manifest.totalBytes(), dispatch.authorizationScope().definitionSnapshot()));
    }

    /**
     * Resolves the exact object-free template of one complete published generation for a frozen
     * durable consumer before its task split window is allocated. The publication tenant,
     * artifact, generation, source snapshot, dependency set, format and original build owner are
     * all verified here; exact task source coverage is still verified when tasks materialize.
     */
    public Optional<CompleteTemplate> resolveCompleteTemplate(GenerationResolutionIntent intent) {
        if (store == null) {
            return Optional.empty();
        }
        Objects.requireNonNull(intent, "intent must not be null");
        if (intent.coverage() != GenerationSourceCoverage.COMPLETE_GENERATION) {
            return Optional.empty();
        }
        GenerationManifest manifest = store.findPublishedGeneration(
                intent.tenantId(), intent.artifactId(), intent.generation(), intent.sourceSnapshot())
                .orElse(null);
        if (manifest == null) {
            return Optional.empty();
        }
        PublishedGenerationBindingValidator.validateManifest(intent, manifest);
        if (intent.expectedDependencies()
                .filter(expected -> !expected.equals(manifest.dependencySet())).isPresent()) {
            return Optional.empty();
        }
        if (manifest.dependencySet().nativeGeneratedVectorIdentity(
                manifest.sourceId(), manifest.sourceSnapshot()).isPresent()) {
            // A generated ANN input requires its original live source window and model proof.
            return Optional.empty();
        }
        GenerationOutputFormat contract = PublishedGenerationBindingValidator.requireFormatContract(
                manifest.formatId(), manifest.artifactType());
        long sourceRoles = contract.sourceMapRoles().values().stream()
                .filter(role -> role.scope() == GenerationOutputScope.SOURCE_OBJECT)
                .count();
        long finalizeRoles = contract.generationFinalizeRoles().size();
        long sourceObjects = sourceRoles <= 0 ? -1
                : (manifest.objectCount() - finalizeRoles) / sourceRoles;
        if (sourceRoles <= 0 || manifest.objectCount() < finalizeRoles
                || (manifest.objectCount() - finalizeRoles) % sourceRoles != 0
                || sourceObjects <= 0 || sourceObjects > Integer.MAX_VALUE) {
            return Optional.empty();
        }
        GenerationDispatchSpec dispatch = store.findDispatchSpec(manifest.tenantId(), manifest.jobId())
                .orElseThrow(() -> new IllegalStateException(
                        "published artifact has no immutable dispatch specification"));
        ArtifactWriteBinding writeTemplate = loadWriteTemplate(dispatch);
        PublishedGenerationBindingValidator.validateWriteTemplate(manifest, writeTemplate);
        var resolved = new ResolvedTemplate(bindingTemplate(manifest, writeTemplate),
                manifest.rowCount(), manifest.totalBytes(),
                dispatch.authorizationScope().definitionSnapshot());
        return Optional.of(new CompleteTemplate(resolved, Math.toIntExact(sourceObjects)));
    }

    /** Verified binding, resource totals and definition from the admitted publication and dispatch specification. */
    public record ResolvedTemplate(ArtifactBinding binding, long rowCount, long totalBytes,
                                   Optional<DefinitionSnapshot> definitionSnapshot) {}

    /** Complete published template with its exact source-object count derived from the format contract. */
    public record CompleteTemplate(ResolvedTemplate template, int sourceObjectCount) {
        public CompleteTemplate {
            Objects.requireNonNull(template, "template");
            if (sourceObjectCount <= 0) {
                throw new IllegalArgumentException("complete published artifact requires source objects");
            }
        }
    }

    private static boolean matchesCoverage(GenerationSourceCoverage coverage, long published, long requested) {
        return coverage == GenerationSourceCoverage.COMPLETE_GENERATION ? published == requested
                : published >= requested;
    }

    private boolean matchesPublishedSourceRanges(
            GenerationManifest manifest, Map<String, String> requested, boolean generatedAnn) {
        if (!generatedAnn) {
            return matchesPublishedSourceRanges(manifest, requested);
        }
        // Generated ANN's original authorized reads use bounded source
        // windows. Do not accumulate the entire persisted canonical split
        // byte roster during its preceding immutable range check.
        var ordered = requested.keySet().stream().sorted().toList();
        for (int first = 0; first < ordered.size();) {
            int last = first + Math.min(GenerationJobStore.GENERATED_ANN_SOURCE_WINDOW, ordered.size() - first);
            var window = new LinkedHashMap<String, String>();
            for (int i = first; i < last; i++) {
                String key = ordered.get(i);
                window.put(key, requested.get(key));
            }
            if (!matchesPublishedSourceRanges(manifest, window)) {
                return false;
            }
            first = last;
        }
        return true;
    }

    private boolean matchesPublishedSourceRanges(
            GenerationManifest manifest, Map<String, String> requested) {
        Map<String, GenerationSplit> stored = store.loadPublishedSourceSplits(
                manifest.tenantId(), manifest.jobId(), requested.keySet());
        return matchesSourceRanges(stored,requested);
    }

    private static boolean matchesSourceRanges(Map<String,GenerationSplit> stored,Map<String,String> requested) {
        if (!stored.keySet().equals(requested.keySet())) return false;
        for (var entry : stored.entrySet()) {
            final DataSplit split;
            try {
                split = DataSplit.parseFrom(entry.getValue().canonicalSplitBytes());
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Published canonical source split is malformed", malformed);
            }
            if (!entry.getKey().equals(split.getDataObjectId())
                    || !org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(split)
                            .equals(requested.get(entry.getKey()))) {
                return false;
            }
        }
        return true;
    }

    private static Optional<Map<String, String>> splitIdentities(
            List<DataSplit> splits) {
        Map<String, String> identities = new LinkedHashMap<>();
        for (DataSplit split : splits) {
            String splitId = org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(split);
            if (identities.put(split.getDataObjectId(), splitId) != null) {
                return Optional.empty();
            }
        }
        return Optional.of(Map.copyOf(identities));
    }

    static ArtifactBinding bindingTemplate(
            GenerationManifest manifest, ArtifactWriteBinding writeTemplate) {
        var builder = ArtifactBinding.newBuilder()
                .setArtifactId(manifest.artifactId())
                .setArtifactType(manifest.artifactType())
                .setGeneration(manifest.generation())
                .setSourceId(manifest.sourceId())
                .setSourceSnapshot(manifest.sourceSnapshot())
                .setArtifactCreatedAtEpochMs(manifest.publishedAt().toEpochMilli())
                .setReadEpoch(manifest.manifestSha256())
                .setManifestUri(manifest.manifestUri())
                .setManifestChecksum(PublishedGenerationBindingValidator.sha256(
                        manifest.manifestSha256()))
                .setFormat(writeTemplate.getFormat())
                .addAllProperties(writeTemplate.getPropertiesList())
                .setRowLocator(writeTemplate.getRowLocator())
                .addAllDependencies(writeTemplate.getDependenciesList())
                .setDependencySetChecksum(writeTemplate.getDependencySetChecksum())
                .setExecutionKind(writeTemplate.getExecutionKind())
                .setEmptyPartitionPolicy(writeTemplate.getEmptyPartitionPolicy());
        if (isIndex(manifest.artifactType())) {
            if (!writeTemplate.hasStorageAuthority()) {
                throw new IllegalStateException("Published index lacks its original read authority; rebuild the index");
            }
            var authority = writeTemplate.getStorageAuthority();
            if (!writeTemplate.getStagingUri().equals(authority.getRootUri())
                    || authority.getExactRevisionScopeSha256().size() != 32
                    || ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority).isEmpty()) {
                throw new IllegalStateException("Published index differs from its original versioned storage");
            }
            builder.setOriginalIndexStorage(authority);
        }
        if (isGenerated(manifest.artifactType()) && writeTemplate.hasStorageAuthority()) {
            // Reconstruct the exact typed original writer scope, never borrow another artifact role.
            var original = GeneratedValueOutputStorageContract.freezeOriginalTemplate(manifest.tenantId(),
                    writeTemplate.getStorageAuthority(), writeTemplate.toBuilder().clearStorageAuthority().build());
            builder.setOriginalGeneratedValuesStorage(original.getStorageAuthority());
        }
        return builder.build();
    }

    /** Retains source pins for physical candidate hydration until the fenced execution anchor is gone. */
    public void retainSnapshotPinsForExecution(
            String tenantId, String executionId, List<OperatorBinding> bindings) {
        retainSnapshotPinsForExecution(tenantId,executionId,bindings,Optional.empty());
    }
    public void retainSnapshotPinsForExecution(String tenantId,String executionId,List<OperatorBinding> bindings,Optional<LiveRead> live){
        requireText(tenantId, "tenantId");
        requireText(executionId, "executionId");
        if(foreground!=null && nativeIndexes!=null){
            for(var op:bindings)for(var artifact:op.getArtifactsList()){
                if(isGenerated(artifact.getArtifactType()))continue;
                var owner=live.orElseThrow();
                if(!owner.anchor().executionId().equals(executionId)||!isIndex(artifact.getArtifactType()))throw Overlay.invalidOverlay();
                var read=publicationRead(artifact);
                var v=nativeIndexes.open(tenantId,owner,read.sourceId(),read.sourceSnapshot(),read.artifactId(),read.generation()).orElseThrow();
                if(!v.template().binding().equals(artifact))throw Overlay.invalidOverlay();
            }
            return;
        }
        if (foreground!=null && bindings.stream().flatMap(v->v.getArtifactsList().stream()).anyMatch(v->!isGenerated(v.getArtifactType()))) {
            throw new IllegalStateException("Index reads require their independent qualification");
        }
        bindings.stream().flatMap(binding -> binding.getArtifactsList().stream())
                .filter(artifact -> isIndex(artifact.getArtifactType()))
                .filter(artifact -> artifact.getDependenciesList().stream()
                        .noneMatch(dependency -> dependency.getKind().startsWith("GENERATED_VECTOR_")))
                .map(artifact -> new PublicationRead(artifact.getArtifactId(), artifact.getGeneration(),
                        artifact.getSourceId(), artifact.getSourceSnapshot(), artifact.getReadEpoch()))
                .distinct()
                .forEach(read -> store.retainSnapshotPinForExecution(
                        tenantId, read.artifactId(), read.generation(), read.sourceSnapshot(), executionId));
    }

    /** Reads each publication once for the assigned sources in an exact live dispatch window. */
    public List<List<OperatorBinding>> materializeForTasks(
            String tenantId, List<OperatorBinding> bindings, List<List<DataSplit>> taskSplits) {
        return materializeForTasks(tenantId, Optional.empty(), bindings, taskSplits);
    }

    /** Dispatch carries the original backend-issued anchor, never just a query identifier from a client. */
    public List<List<OperatorBinding>> materializeForTasks(String tenantId, Optional<LiveRead> liveAnchor,
            List<OperatorBinding> bindings, List<List<DataSplit>> taskSplits) {
        requireText(tenantId, "tenantId");
        Objects.requireNonNull(liveAnchor, "liveAnchor");
        if (taskSplits.isEmpty()) return List.of();

        Map<PublicationRead, ArtifactBinding> templates = new LinkedHashMap<>();
        for (var binding : bindings) {
            for (var artifact : binding.getArtifactsList()) {
                templates.putIfAbsent(publicationRead(artifact), artifact);
            }
        }
        if (templates.isEmpty()) return java.util.Collections.nCopies(taskSplits.size(), List.copyOf(bindings));

        List<Map<PublicationRead, PublishedInput>> prepared = new ArrayList<>(taskSplits.size());
        for (var splits : taskSplits) {
            splits.forEach(GenerationSourceSplitValidator::validateSplit);
            prepared.add(new HashMap<>());
        }
        templates.forEach((read, template) -> loadWindow(tenantId, liveAnchor, read, template, taskSplits, prepared));
        List<List<OperatorBinding>> result = new ArrayList<>(taskSplits.size());
        for (int partition = 0; partition < taskSplits.size(); partition++) {
            result.add(materializeValidated(bindings, taskSplits.get(partition), prepared.get(partition),
                    liveAnchor.map(LiveRead::anchor)));
        }
        return List.copyOf(result);
    }

    private void loadWindow(String tenantId, Optional<LiveRead> liveAnchor, PublicationRead read,
            ArtifactBinding template,
            List<List<DataSplit>> taskSplits, List<Map<PublicationRead, PublishedInput>> prepared) {
        var taskSources = taskSplits.stream().map(splits -> matchingSourceObjects(template, splits)).toList();
        Set<String> windowSources = new HashSet<>();
        taskSources.forEach(windowSources::addAll);
        if(foreground!=null && nativeIndexes!=null && isIndex(template.getArtifactType())){
            var n=nativeIndexes.open(tenantId,liveAnchor.orElseThrow(),read.sourceId(),read.sourceSnapshot(),read.artifactId(),read.generation()).orElseThrow();
            var expected=n.template().binding();
            if(!publicationRead(expected).equals(read)|| !expected.equals(template))throw Overlay.invalidOverlay();
            var receipts = new ArrayList<GenerationJobStore.GeneratedAnnRead>();
            if (requiresQualifiedGeneratedVectorInput(n.manifest())) {
                forEachGeneratedAnnWindow(n, liveAnchor.orElseThrow(), taskSplits, receipts::add);
            }
            for(int i=0;i<taskSplits.size();i++){
                var assigned=taskSplits.get(i).stream().filter(d->d.getSourceId().equals(n.manifest().sourceId())).toList();
                if(!assigned.isEmpty()&&!n.covers(assigned))throw Overlay.invalidOverlay();
                var ids=taskSources.get(i);
                var outputs=n.outputs().stream().filter(o->o.scope()==GenerationOutputScope.GENERATION||ids.contains(o.sourceObjectId())).toList();
                prepared.get(i).put(read, new PublishedInput(n.manifest(), outputs, ids, Optional.of(n.dispatch()),
                        receiptsFor(receipts, ids)));
            }
            return;
        }
        if (foreground!=null) {
            if (!isGenerated(template.getArtifactType())) throw new IllegalStateException("Only held generated overlays are installed");
            var overlay=foreground.held(tenantId,liveAnchor.orElseThrow(),read);
            var manifest=overlay.manifest();
            var expected=bindingTemplate(manifest,loadWriteTemplate(overlay.dispatch()));
            if (!read.equals(publicationRead(expected)) || !expected.equals(template)) throw Overlay.invalidOverlay();
            for (int index=0;index<taskSources.size();index++) {
                var ids=taskSources.get(index);
                var selectedSplits=taskSplits.get(index).stream().filter(split->split.getSourceId().equals(manifest.sourceId())).toList();
                if (!selectedSplits.isEmpty()) overlay.template(new GenerationResolutionIntent(tenantId,read.artifactId(),
                        manifest.artifactType(),read.generation(),read.sourceId(),read.sourceSnapshot(),
                        GenerationSourceCoverage.QUERY_SOURCE_SUBSET,Optional.of(manifest.dependencySet())),selectedSplits);
                var outputs=overlay.outputs().stream().filter(output->ids.contains(output.sourceObjectId())).toList();
                prepared.get(index).put(read,new PublishedInput(manifest,outputs,ids,Optional.of(overlay.dispatch())));
            }
            return;
        }
        GenerationManifest manifest = store.findPublishedGeneration(
                tenantId, read.artifactId(), read.generation(), read.sourceSnapshot())
                .orElseThrow(() -> new IllegalStateException("pinned artifact generation is no longer published"));
        List<GenerationJobStore.GeneratedAnnRead> generatedAnn = List.of();
        List<GenerationOutput> scopedOutputs;
        if (requiresQualifiedGeneratedVectorInput(manifest)) {
            var receipts = new ArrayList<GenerationJobStore.GeneratedAnnRead>();
            forEachGeneratedAnnWindow(manifest, liveAnchor.orElseThrow(() ->
                    new IllegalStateException(
                            "Published index lacks its independently qualified generated VECTOR input")),
                    queryWindowSplits(template.getSourceId(), taskSplits), receipts::add);
            // Keep the genuine transaction receipts. Never synthesize a receipt which
            // claims a larger roster was verified on one original query transaction.
            generatedAnn = List.copyOf(receipts);
            scopedOutputs = exactGeneratedAnnOutputs(generatedAnn);
        } else {
            scopedOutputs = store.loadPublishedOutputs(manifest.tenantId(), manifest.jobId(), windowSources);
        }
        var originalDispatch = isGenerated(manifest.artifactType())
                ? Optional.of(store.findDispatchSpec(tenantId, manifest.jobId()).orElseThrow(() ->
                        new IllegalStateException("Generated publication lacks its original durable graph")))
                : Optional.<GenerationDispatchSpec>empty();
        List<GenerationOutput> generationOutputs = new ArrayList<>();
        Map<String, List<GenerationOutput>> sourceOutputs = new HashMap<>();
        for (var output : scopedOutputs) {
            if (output.scope() == GenerationOutputScope.GENERATION) {
                generationOutputs.add(output);
            } else if (output.scope() == GenerationOutputScope.SOURCE_OBJECT
                    && windowSources.contains(output.sourceObjectId())) {
                sourceOutputs.computeIfAbsent(output.sourceObjectId(), ignored -> new ArrayList<>()).add(output);
            } else {
                throw new IllegalStateException("artifact object lookup returned an unexpected scope");
            }
        }
        for (int partition = 0; partition < taskSources.size(); partition++) {
            var sourceIds = taskSources.get(partition);
            List<GenerationOutput> outputs = new ArrayList<>(generationOutputs);
            for (String sourceId : sourceIds) {
                outputs.addAll(sourceOutputs.getOrDefault(sourceId, List.of()));
            }
            prepared.get(partition).put(read,
                    new PublishedInput(manifest, outputs, sourceIds, originalDispatch, receiptsFor(generatedAnn, sourceIds)));
        }
    }

    private static List<GenerationJobStore.GeneratedAnnRead> receiptsFor(
            List<GenerationJobStore.GeneratedAnnRead> receipts, Set<String> ids) {
        if (receipts.isEmpty()) return List.of();
        var selected = receipts.stream().filter(receipt ->
                !java.util.Collections.disjoint(receipt.sourceObjects(), ids)).toList();
        // A task without this source may still need the shared generation outputs.
        return selected.isEmpty() ? List.of(receipts.get(0)) : selected;
    }

    /** Pure task-local materialization from immutable evidence read on the claim transaction's connection. */
    public static List<OperatorBinding> materializePrepared(
            List<OperatorBinding> bindings, List<DataSplit> splits,
            Map<PublicationRead, PublishedInput> publications) {
        return materializePrepared(bindings, splits, publications, Optional.empty());
    }

    /** Preserves the original prepared owner when validating its transaction-issued publication evidence. */
    public static List<OperatorBinding> materializePrepared(List<OperatorBinding> bindings, List<DataSplit> splits,
            Map<PublicationRead, PublishedInput> publications, Optional<ExecutionAnchor> owner) {
        splits.forEach(GenerationSourceSplitValidator::validateSplit);
        return materializeValidated(bindings, splits, publications, owner);
    }

    private static List<OperatorBinding> materializeValidated(
            List<OperatorBinding> bindings, List<DataSplit> splits,
            Map<PublicationRead, PublishedInput> publications, Optional<ExecutionAnchor> owner) {
        Set<PublicationRead> required = bindings.stream().flatMap(binding -> binding.getArtifactsList().stream())
                .map(PublishedGenerationBindingResolver::publicationRead).collect(java.util.stream.Collectors.toSet());
        if (!required.equals(publications.keySet())) {
            throw new IllegalStateException(
                    "Prepared publication evidence differs from immutable stage read templates");
        }
        return bindings.stream().map(binding -> {
            if (binding.getArtifactsCount() == 0) return binding;
            var result = binding.toBuilder().clearArtifacts();
            for (var artifact : binding.getArtifactsList()) {
                result.addArtifacts(materializePrepared(
                        artifact, splits, publications.get(publicationRead(artifact)), owner));
            }
            return result.build();
        }).toList();
    }

    /** Extracts only an immutable published pointer; runtime objects, capabilities and credentials are forbidden. */
    public static PublicationRead publicationRead(ArtifactBinding artifact) {
        if (artifact.getSplitObjectsCount() != 0 || artifact.hasBindingChecksum()) {
            throw new IllegalArgumentException("Stage read template must be unsigned and object-free");
        }
        return new PublicationRead(artifact.getArtifactId(), artifact.getGeneration(), artifact.getSourceId(),
                artifact.getSourceSnapshot(), artifact.getReadEpoch());
    }

    private static Set<String> matchingSourceObjects(ArtifactBinding template, List<DataSplit> splits) {
        Set<String> result = new HashSet<>();
        for (DataSplit split : splits) {
            if (split.getSourceId().equals(template.getSourceId())) {
                if (!split.getSourceSnapshot().equals(template.getSourceSnapshot())) {
                    throw new IllegalArgumentException("task split differs from the pinned artifact source snapshot");
                }
                result.add(split.getDataObjectId());
            }
        }
        if (result.isEmpty()) throw new IllegalArgumentException("artifact source has no exact task-local splits");
        return Set.copyOf(result);
    }

    private static Map<String, GenerationJobStore.GeneratedAnnQuerySource> queryWindowSplits(
            String source, List<List<DataSplit>> tasks) {
        var selected = new HashMap<String, GenerationJobStore.GeneratedAnnQuerySource>();
        for (var splits : tasks) {
            for (var split : splits) {
                if (!source.equals(split.getSourceId())) continue;
                if (!split.hasCatalog()) throw new IllegalStateException("Generated ANN has no exact query catalog");
                var identity = new GenerationJobStore.GeneratedAnnQuerySource(
                        org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(split),
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(split.getCatalog().toByteArray()));
                var earlier = selected.putIfAbsent(split.getDataObjectId(), identity);
                if (earlier != null && !earlier.equals(identity)) {
                    throw new IllegalStateException("Generated ANN read repeats a source with conflicting splits");
                }
            }
        }
        return Map.copyOf(selected);
    }

    /** Equal totals cannot certify an index that dropped rows in one source and duplicated another. */
    private static Map<String, Long> sourceRows(Map<String, GenerationSplit> splits, List<GenerationOutput> outputs) {
        var rows = new HashMap<String, Long>();
        for (var output : outputs) {
            if (!"ROW_LOCATORS".equals(output.objectRole())) continue;
            if (output.scope() != GenerationOutputScope.SOURCE_OBJECT
                    || rows.putIfAbsent(output.sourceObjectId(), output.rowCount()) != null) {
                throw Overlay.invalidOverlay();
            }
        }
        if (!rows.keySet().equals(splits.keySet())) throw Overlay.invalidOverlay();
        return rows;
    }

    /** Both holds were admitted in the same Meta operation. Reopen the exact overlay for this reader. */
    private void forEachGeneratedAnnWindow(NativeIndexWindow index, LiveRead reader, List<List<DataSplit>> tasks,
            Consumer<GenerationJobStore.GeneratedAnnRead> completed) {
        var manifest = index.manifest();
        var identity = manifest.dependencySet().nativeGeneratedVectorIdentity(
                manifest.sourceId(), manifest.sourceSnapshot()).orElseThrow();
        var selected = identity.publication();
        var read = new PublicationRead(selected.artifactId(), selected.generation(), manifest.sourceId(),
                manifest.sourceSnapshot(), selected.manifestSha256());
        var overlay = foreground.held(manifest.tenantId(), reader, read);
        var original = overlay.manifest();
        var physical = GenerationDependencySet.nativeSourceSnapshot(read.sourceId(), read.sourceSnapshot(),
                identity.source());
        if (!read.manifestSha256().equals(original.manifestSha256())
                || !index.splits().keySet().equals(overlay.splits().keySet())
                || manifest.rowCount() != original.rowCount()
                || !sourceRows(index.splits(), index.outputs()).equals(sourceRows(overlay.splits(), overlay.outputs()))) {
            throw Overlay.invalidOverlay();
        }
        var intent = new GenerationResolutionIntent(manifest.tenantId(), read.artifactId(),
                GenerationOutputTypeIds.GENERATED_COLUMN_VALUES, read.generation(), read.sourceId(),
                read.sourceSnapshot(), GenerationSourceCoverage.QUERY_SOURCE_SUBSET, Optional.of(physical));
        for (var task : tasks) {
            var assigned = task.stream().filter(d -> d.getSourceId().equals(read.sourceId())).toList();
            if (!assigned.isEmpty()) {
                var definition = overlay.template(intent, assigned).definitionSnapshot()
                        .orElseThrow(Overlay::invalidOverlay).declaration();
                if (!definition.schemaSha256().equals(selected.schemaSha256())
                        || !definition.generatedColumnsSha256().equals(selected.generatedColumnsSha256())) {
                    throw Overlay.invalidOverlay();
                }
            }
        }
        var sources = queryWindowSplits(read.sourceId(), tasks);
        var deployments = sources.values().stream().map(GenerationJobStore.GeneratedAnnQuerySource::catalogDeploymentSha256)
                .distinct().toList();
        if (generatedAnnModels == null || deployments.size() != 1) throw Overlay.invalidOverlay();
        sources.forEach((id, source) -> GeneratedAnnReportEvidence.requireQuerySplit(
                index.splits().get(id).canonicalSplitBytes(), overlay.splits().get(id).canonicalSplitBytes(),
                deployments.get(0), source.catalogDeploymentSha256(), source.splitId()));
        generatedAnnModels.require(reader.principal(), manifest, index.dispatch(), overlay.dispatch(), deployments.get(0));
        forEachWindow(sources, window -> {
            var outputs = index.outputs().stream().filter(output -> output.scope() == GenerationOutputScope.GENERATION
                    || window.containsKey(output.sourceObjectId())).toList();
            completed.accept(new GenerationJobStore.GeneratedAnnRead(manifest, reader.anchor(), window, outputs));
        });
    }

    private void forEachGeneratedAnnWindow(GenerationManifest manifest, LiveRead reader,
            Map<String, GenerationJobStore.GeneratedAnnQuerySource> sources,
            Consumer<GenerationJobStore.GeneratedAnnRead> completed) {
        var check = generatedAnnModels;
        if (check == null) {
            throw new IllegalStateException("Published index lacks its independently qualified generated VECTOR input");
        }
        forEachWindow(sources, selected -> {
            var receipt = store.retainGeneratedAnnRead(manifest, reader.anchor(), reader.principal(),
                    Map.copyOf(selected), (index, build, input, deployment) ->
                            check.require(reader.principal(), index, build, input, deployment));
            if (!manifest.equals(receipt.manifest()) || !reader.anchor().equals(receipt.anchor())
                    || !selected.equals(receipt.sources())) {
                throw new IllegalStateException(
                        "Generated ANN transaction differs from its exact fenced source window");
            }
            completed.accept(receipt);
        });
    }

    private static void forEachWindow(Map<String, GenerationJobStore.GeneratedAnnQuerySource> sources,
            Consumer<Map<String, GenerationJobStore.GeneratedAnnQuerySource>> read) {
        if (sources.isEmpty()) {
            throw new IllegalStateException("Generated ANN has no exact selected source window");
        }
        var ordered = sources.keySet().stream().sorted().toList();
        for (int first = 0; first < ordered.size();) {
            int last = first + Math.min(GenerationJobStore.GENERATED_ANN_SOURCE_WINDOW, ordered.size() - first);
            var selected = new LinkedHashMap<String, GenerationJobStore.GeneratedAnnQuerySource>();
            for (int i = first; i < last; i++) {
                var key = ordered.get(i);
                selected.put(key, sources.get(key));
            }
            read.accept(Map.copyOf(selected));
            first = last;
        }
    }

    private static List<GenerationOutput> exactGeneratedAnnOutputs(List<GenerationJobStore.GeneratedAnnRead> receipts) {
        var byId = new LinkedHashMap<String, GenerationOutput>();
        Set<GenerationOutput> common = null;
        for (var receipt : receipts) {
            var generation = new HashSet<GenerationOutput>();
            var localIds = new HashSet<String>();
            for (var output : receipt.outputs()) {
                if (!localIds.add(output.objectId())
                        || (output.scope() != GenerationOutputScope.GENERATION
                            && (output.scope() != GenerationOutputScope.SOURCE_OBJECT
                                || !receipt.sourceObjects().contains(output.sourceObjectId())))) {
                    throw new IllegalStateException("Generated ANN transaction returned an unexpected output scope");
                }
                if (output.scope() == GenerationOutputScope.GENERATION) {
                    generation.add(output);
                }
                var previous = byId.putIfAbsent(output.objectId(), output);
                if (previous != null && (output.scope() != GenerationOutputScope.GENERATION
                        || !previous.equals(output))) {
                    throw new IllegalStateException("Generated ANN transaction outputs disagree across source windows");
                }
            }
            if (common != null && !common.equals(generation)) {
                throw new IllegalStateException(
                        "Generated ANN transaction shared outputs differ across source windows");
            }
            common = generation;
        }
        return List.copyOf(byId.values());
    }

    private static boolean requiresQualifiedGeneratedVectorInput(GenerationManifest manifest) {
        return manifest.dependencySet().nativeGeneratedVectorIdentity(
                manifest.sourceId(), manifest.sourceSnapshot()).isPresent();
    }

    private static void requireGeneratedAnnEvidence(PublishedInput evidence, Optional<ExecutionAnchor> owner,
            List<DataSplit> splits) {
        if (!requiresQualifiedGeneratedVectorInput(evidence.manifest())) return;
        var receipts = evidence.generatedAnnReads();
        if (receipts.isEmpty()) {
            throw new IllegalStateException("Published index lacks its independently qualified generated VECTOR input");
        }
        var allSources = new HashMap<String, GenerationJobStore.GeneratedAnnQuerySource>();
        for (var original : receipts) {
            if (owner.filter(original.anchor()::equals).isEmpty() || !original.manifest().equals(evidence.manifest())) {
                throw new IllegalStateException("Generated ANN prepared evidence differs from its fenced query window");
            }
            original.sources().forEach((key, source) -> {
                if (allSources.putIfAbsent(key, source) != null) {
                    throw new IllegalStateException(
                            "Generated ANN prepared evidence repeats an original source window");
                }
            });
        }
        var selected = queryWindowSplits(evidence.manifest().sourceId(), List.of(splits));
        if (!selected.keySet().equals(evidence.sourceObjectIds())
                || !allSources.entrySet().containsAll(selected.entrySet())) {
            throw new IllegalStateException("Generated ANN prepared evidence differs from its fenced query window");
        }
        var expected = exactGeneratedAnnOutputs(receipts).stream()
                .filter(output -> output.scope() == GenerationOutputScope.GENERATION
                        || evidence.sourceObjectIds().contains(output.sourceObjectId())).toList();
        if (expected.size() != evidence.outputs().size()
                || !new HashSet<>(expected).equals(new HashSet<>(evidence.outputs()))) {
            throw new IllegalStateException("Generated ANN prepared evidence differs from its fenced query window");
        }
    }

    private static ArtifactBinding materializePrepared(ArtifactBinding template, List<DataSplit> splits,
            PublishedInput evidence, Optional<ExecutionAnchor> owner) {
        publicationRead(template);
        Set<String> sourceObjectIds = matchingSourceObjects(template, splits);
        if (!sourceObjectIds.equals(evidence.sourceObjectIds())) {
            throw new IllegalStateException("Prepared publication source coverage differs from exact task inputs");
        }
        PublishedGenerationBindingValidator.validateTemplateAgainstManifest(template, evidence.manifest());
        requireGeneratedAnnEvidence(evidence, owner, splits);
        List<GenerationOutput> outputs = evidence.outputs();
        PublishedGenerationBindingValidator.validateObjectCoverage(
                template, sourceObjectIds, outputs);

        if (isIndex(template.getArtifactType()) && !template.hasOriginalIndexStorage()) {
            throw new IllegalStateException("Published index lacks its original read authority; rebuild the index");
        }
        if (isGenerated(template.getArtifactType())) {
            var originalDispatch = evidence.originalDispatch().orElseThrow(() ->
                    new IllegalStateException("Prepared generated publication lacks its original durable graph"));
            if (!originalDispatch.tenantId().equals(evidence.manifest().tenantId())
                    || !originalDispatch.jobId().equals(evidence.manifest().jobId())) {
                throw new IllegalStateException("Generated publication differs from original durable graph owner");
            }
            var originalWrite = loadWriteTemplate(originalDispatch);
            PublishedGenerationBindingValidator.validateWriteTemplate(evidence.manifest(), originalWrite);
            var originalBinding = bindingTemplate(evidence.manifest(), originalWrite);
            if (template.hasOriginalIndexStorage()
                    || template.hasOriginalGeneratedValuesStorage()
                        != originalBinding.hasOriginalGeneratedValuesStorage()
                    || !template.getOriginalGeneratedValuesStorage().equals(
                            originalBinding.getOriginalGeneratedValuesStorage())) {
                throw new IllegalStateException("Generated publication differs from original versioned authority");
            }
        } else if (template.hasOriginalGeneratedValuesStorage()) {
            throw new IllegalStateException("Generated storage authority cannot supply another artifact role");
        }
        ArtifactBinding.Builder builder = template.toBuilder();
        outputs.stream()
                .sorted(java.util.Comparator
                        .comparing(GenerationOutput::sourceObjectId)
                        .thenComparingInt(GenerationOutput::ordinal)
                        .thenComparing(GenerationOutput::objectId))
                .map(PublishedGenerationBindingValidator::toProtocolObject)
                .forEach(object -> {
                    if (template.hasOriginalIndexStorage()
                            && ArtifactStorageAuthorityContract
                                    .requireQualifiedTypedRevision(template.getOriginalIndexStorage(), object)
                                    .isEmpty()) {
                        throw new IllegalStateException("Published index member lacks its exact version");
                    }
                    builder.addSplitObjects(object);
                });
        if (template.hasOriginalGeneratedValuesStorage()) {
            builder.getSplitObjectsList().stream().collect(java.util.stream.Collectors.groupingBy(
                    org.pangrova.protocol.v2.ArtifactObject::getSourceObjectId)).values().forEach(members ->
                    GeneratedValueOutputStorageContract.requirePublishedPair(
                            template.getOriginalGeneratedValuesStorage(), members));
        }
        return PublishedGenerationBindingChecksum.sign(builder.build());
    }

    private static boolean isGenerated(String artifactType) {
        return GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(artifactType);
    }

    private static boolean isIndex(String artifactType) {
        return GenerationOutputTypeIds.TEXT_INDEX.equals(artifactType)
                || GenerationOutputTypeIds.VECTOR_INDEX.equals(artifactType);
    }

    private static ArtifactWriteBinding loadWriteTemplate(GenerationDispatchSpec dispatch) {
        byte[] bytes = dispatch.stageGraph().stages().stream()
                .filter(stage -> stage.pageKind()
                        == org.pangrova.generation.api.enums.GenerationPageKind.SOURCE_MAP)
                .findFirst().orElseThrow(() ->
                        new IllegalStateException("published source artifact has no source stage"))
                .bindingSetBytes();
        try {
            OperatorBindingSet set = OperatorBindingSet.parseFrom(bytes);
            if (!set.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalStateException(
                        "published artifact dispatch binding set is not canonical");
            }
            List<OperatorBinding> outputBindings = set.getBindingsList().stream()
                    .filter(OperatorBinding::hasOutputArtifact)
                    .toList();
            if (outputBindings.size() != 1) {
                throw new IllegalStateException(
                        "published artifact dispatch must contain one output binding");
            }
            return outputBindings.get(0).getOutputArtifact();
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalStateException(
                    "published artifact dispatch binding set is malformed", failure);
        }
    }

    /** Exact immutable identity requested by a feature-neutral artifact consumer. */
    public record GenerationResolutionIntent(
            String tenantId,
            String artifactId,
            String artifactType,
            String generation,
            String sourceId,
            String sourceSnapshot,
            GenerationSourceCoverage coverage,
            Optional<GenerationDependencySet> expectedDependencies) {

        public GenerationResolutionIntent {
            requireText(tenantId, "tenantId");
            requireText(artifactId, "artifactId");
            requireText(artifactType, "artifactType");
            requireText(generation, "generation");
            requireText(sourceId, "sourceId");
            requireText(sourceSnapshot, "sourceSnapshot");
            Objects.requireNonNull(coverage, "coverage");
            Objects.requireNonNull(expectedDependencies, "expectedDependencies");
        }
    }
}
