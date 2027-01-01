/*

 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification.IndependentTarget;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.common.text.Utf8Order;
import java.util.Map;

import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.generation.api.graph.GenerationStageGraph;

import com.google.protobuf.ByteString;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Type;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.generation.ProtectedSourceSchemaVerifier;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;

import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.scheduler.placement.WorkerCapabilityMatcher;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.planner.generation.GenerationPlan;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.file.api.profile.CurrentStorageProfile;
import org.pangrova.protocol.v2.TabularOutputCohort;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.security.api.enums.Privilege;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Shared protected relational Native export planner. */
final class DurableTabularExportPlanner {

    private static final int MAX_ATTEMPTS = 5;
    private static final long MEMORY_BYTES = 1024L * 1024 * 1024;
    private static final long SPILL_BYTES = 4L * 1024 * 1024 * 1024;
    private static final long TIMEOUT_MILLIS = Duration.ofHours(1).toMillis();

    private final SnapshotGenerationSplitPlanner splitPlanner;
    private final String baseArtifactUri;
    private final CatalogRegistry catalogs;
    private final CurrentStorageProfile profiles;
    private final long retainedComputeSourceReadBytesPerTask;
    private final Optional<GeneratedExportAdmission> generatedExports;

    private interface OpenGenerated {
        org.pangrova.coordinator.generation.read.DurableGeneratedReads open(ExportDefinition definition,String principal);
    }
    record GeneratedExportAdmission(OpenGenerated source, WorkerSelector workers) {
        GeneratedExportAdmission(GeneratedValueGenerationBindingResolver fixed,WorkerSelector workers) {
            this((definition,principal)->Objects.requireNonNull(fixed),workers);
        }
        static GeneratedExportAdmission dataset(TrainingDatasetStatementService.GeneratedInputs inputs,WorkerSelector workers) {
            return new GeneratedExportAdmission((d,principal)->{
                if(d.kind()!=CatalogExportKind.TRAINING_DATASET)throw validation("Expected original Dataset export version");
                var id=new org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId(d.tenantId(),d.catalog(),d.schema(),d.name());
                return inputs.open(new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key(id,d.version()),principal);
            },workers);
        }
        GeneratedExportAdmission {
            Objects.requireNonNull(source);
            Objects.requireNonNull(workers);
        }
    }

    /** Uses actual pinned connector splits and the sole durable artifact store. */
    DurableTabularExportPlanner(SnapshotGenerationSplitPlanner splitPlanner,
            String baseArtifactUri, CatalogRegistry catalogRegistry) {
        this(splitPlanner, baseArtifactUri, catalogRegistry, name -> Optional.empty());
    }

    /** The new export planner borrows only its existing current profile metadata authority. */
    DurableTabularExportPlanner(SnapshotGenerationSplitPlanner splitPlanner,
            String baseArtifactUri, CatalogRegistry catalogRegistry, CurrentStorageProfile profiles) {
        this(splitPlanner, baseArtifactUri, catalogRegistry, profiles, 0);
    }

    DurableTabularExportPlanner(SnapshotGenerationSplitPlanner splitPlanner,
            String baseArtifactUri, CatalogRegistry catalogRegistry, CurrentStorageProfile profiles,
            long retainedComputeSourceReadBytesPerTask) {
        this(splitPlanner, baseArtifactUri, catalogRegistry, profiles, retainedComputeSourceReadBytesPerTask,
                Optional.empty());
    }

    DurableTabularExportPlanner(SnapshotGenerationSplitPlanner splitPlanner,
            String baseArtifactUri, CatalogRegistry catalogRegistry, CurrentStorageProfile profiles,
            long retainedComputeSourceReadBytesPerTask, Optional<GeneratedExportAdmission> generatedExports) {
        if (retainedComputeSourceReadBytesPerTask < 0) {
            throw new IllegalArgumentException("Negative source read budget");
        }
        this.retainedComputeSourceReadBytesPerTask = retainedComputeSourceReadBytesPerTask;
        this.splitPlanner = Objects.requireNonNull(splitPlanner, "splitPlanner must not be null");
        if (baseArtifactUri == null || baseArtifactUri.isBlank()) {
            throw new IllegalArgumentException("baseArtifactUri must not be blank");
        }
        this.baseArtifactUri = baseArtifactUri.replaceAll("/+$", "");
        this.catalogs = Objects.requireNonNull(catalogRegistry);
        this.profiles = Objects.requireNonNull(profiles);
        this.generatedExports = Objects.requireNonNull(generatedExports);
    }

    boolean generatedExportsConfigured() { return generatedExports.isPresent(); }

    /** Revalidate the deployment captured by the durable hold before compiling the export. */
    void validateTrainingStorage(TrainingDatasetSourceRetention.SourceContext source) {
        TrainingDatasetStorageAuthority.validateSource(source, baseArtifactUri + "/v2");
    }

    void validateMaterializedDestination(String catalog, String tenant) {
        TrainingDatasetStorageAuthority.bindDeployment(RetainedCatalogDeployment.open(catalogs, catalog, tenant),
                baseArtifactUri + "/v2", true);
    }

    void validatePublicMaterializedCompilation(AuthorizedRelation compiled) {
        if (hasLocalComputeReads(compiled) && retainedComputeSourceReadBytesPerTask == 0) {
            throw validation("Public materialized compute source read budget must be explicitly configured");
        }
    }

    private static boolean hasLocalComputeReads(AuthorizedRelation compiled) {
        return compiled.stageGraph().stages().stream().anyMatch(stage ->
                !"OUTPUT".equals(stage.taskType()) && !stage.sources().isEmpty());
    }

    void validatePublicMaterializedDestination(String catalog, String tenant) {
        exactS3Target(catalog, tenant);
    }

    String exactS3Target(String catalog, String tenant) {
        return exactTypedTarget(catalog, tenant, false);
    }

    boolean independentOssDestination() {
        return "oss".equals(TrainingDatasetStorageAuthority.canonicalRoot(baseArtifactUri + "/v2", true).getScheme());
    }

    String exactTypedTarget(String catalog, String tenant, boolean oss) {
        var storage = TrainingDatasetStorageAuthority.bindDeployment(
                RetainedCatalogDeployment.open(catalogs, catalog, tenant), baseArtifactUri + "/v2", oss);
        requireTypedDestination(storage, oss);
        return Sha256Digests.sha256Hex(storage.getCatalog().toByteArray());
    }

    private static void requireTypedDestination(ArtifactStorageAuthority storage, boolean oss) {
        if (!oss) {
            requirePublicMaterializedDestination(storage);
        } else if (!org.pangrova.protocol.storage.ArtifactStorageAuthorityContract.isOssCandidate(storage)
                || storage.getExactRevisionScopeSha256().size() != 32) {
            throw validation("Typed Dataset requires an independently qualified exact OSS output destination");
        }
    }

    private static void requirePublicMaterializedDestination(ArtifactStorageAuthority storage) {
        if (!storage.getRequireS3Version() || storage.getExactRevisionScopeSha256().size() != 32) {
            throw validation("Public materialized Dataset requires an exact S3 output destination");
        }
    }

    /** Creates or reuses one exact immutable export job. */
    Prepared prepare(
            ExportDefinition feature,
            String sourceSnapshot,
            ConnectorSession connectorSession,
            String requestedBy,
            java.util.function.Function<ConnectorReadSelection, AuthorizedRelation> compile) {
        return prepare(feature, sourceSnapshot, connectorSession, requestedBy, compile,
                FeatureExportBindingAdmission.NONE);
    }

    /** Creates the export with the model and retrieval bindings its own owners already verified. */
    Prepared prepare(
            ExportDefinition feature,
            String sourceSnapshot,
            ConnectorSession connectorSession,
            String requestedBy,
            java.util.function.Function<ConnectorReadSelection, AuthorizedRelation> compile,
            FeatureExportBindingAdmission admission) {
        return prepareCompiled(feature, sourceSnapshot, connectorSession, requestedBy,
                read -> new FeatureSourceCompiler.CompiledSource(compile.apply(read), List.of()), admission);
    }

    /** Creates the export with the frozen retrieval intents of its own compiler. */
    Prepared prepareCompiled(
            ExportDefinition feature,
            String sourceSnapshot,
            ConnectorSession connectorSession,
            String requestedBy,
            java.util.function.Function<ConnectorReadSelection, FeatureSourceCompiler.CompiledSource> compile,
            FeatureExportBindingAdmission admission) {
        Objects.requireNonNull(admission, "admission");
        if (feature.kind() != CatalogExportKind.FEATURE_VIEW
                || !feature.tenantId().equals(connectorSession.getProperties().get("tenant_id"))
                || !requestedBy.equals(connectorSession.getUser())) {
            throw validation("Feature export requires its original authenticated source owner");
        }
        var source = parseSource(feature.sourceTable());
        var selected = splitPlanner.selectProtected(source, sourceSnapshot, connectorSession);
        var compiledSource = compile.apply(selected.read());
        var compiled = compiledSource.relation();
        ProtectedSourceSchemaVerifier.verifySelected(source, selected.read(), compiled);
        return prepare(feature, sourceSnapshot, connectorSession, requestedBy, compiled, List.of(),
                Optional.of(selected), false, false, Optional.empty(), Optional.empty(), java.util.Set.of(),
                admission.resolve(compiled, compiledSource.frozenRetrievals()));
    }

    /** Restricted training path: callers must validate every retained owner before and after preparation. */
    Prepared prepareRetained(ExportDefinition feature, String requestedBy, AuthorizedRelation compiled,
            List<RetainedTrainingExportSources.Member> members) {
        return prepareRetained(feature, requestedBy, compiled, members, false);
    }

    Prepared prepareRetained(ExportDefinition feature, String requestedBy, AuthorizedRelation compiled,
            List<RetainedTrainingExportSources.Member> members, boolean privateMaterialized) {
        return prepareRetained(feature, requestedBy, compiled, members, privateMaterialized, privateMaterialized);
    }

    Prepared prepareRetained(ExportDefinition feature, String requestedBy, AuthorizedRelation compiled,
            List<RetainedTrainingExportSources.Member> members, boolean materializedVector,
            boolean privateMaterialized) {
        return prepareRetained(feature, requestedBy, compiled, members, materializedVector, privateMaterialized,
                Optional.empty());
    }

    Prepared prepareRetained(ExportDefinition feature, String requestedBy, AuthorizedRelation compiled,
            List<RetainedTrainingExportSources.Member> members, boolean materializedVector,
            boolean privateMaterialized, Optional<String> typedInventory) {
        return prepareRetained(feature, requestedBy, compiled, members, materializedVector,
                privateMaterialized, typedInventory, Optional.empty(), java.util.Set.of());
    }

    Prepared prepareRetained(ExportDefinition feature, String requestedBy, AuthorizedRelation compiled,
            List<RetainedTrainingExportSources.Member> members, boolean materializedVector,
            boolean privateMaterialized, Optional<String> typedInventory,
            Optional<IndependentTarget> targetBinding,
            java.util.Set<String> typedOssWorkers) {
        return prepareRetained(feature, requestedBy, compiled, members, materializedVector, privateMaterialized,
                typedInventory, targetBinding, typedOssWorkers, FeatureExportBindings.NONE);
    }

    /** Retained export with the model and retrieval bindings its own owners already verified. */
    Prepared prepareRetained(ExportDefinition feature, String requestedBy, AuthorizedRelation compiled,
            List<RetainedTrainingExportSources.Member> members, boolean materializedVector,
            boolean privateMaterialized, Optional<String> typedInventory,
            Optional<IndependentTarget> targetBinding,
            java.util.Set<String> typedOssWorkers, FeatureExportBindings bindings) {
        if (targetBinding.isPresent() && (members.size() != 1 || materializedVector || privateMaterialized
                || typedInventory.isEmpty() || feature.catalog().equals(
                        TrainingDatasetSourceRetention.name(members.get(0).hold().source()).catalog()))) {
            throw validation("Independent typed export requires one retained input and a distinct authorized target");
        }
        if (feature.kind() != CatalogExportKind.TRAINING_DATASET || members.isEmpty()
                || (materializedVector && members.size() < 2) || (privateMaterialized && !materializedVector)
                || members.size() > DatasetSourceHold.MAX_SOURCES) {
            throw validation("Training export requires its canonical retained input cohort");
        }
        members = members.stream().sorted((a, b) ->
                Utf8Order.compareUnsigned(a.hold().source().id(), b.hold().source().id())).toList();
        var primary = members.get(0);
        if (!feature.sourceTable().equals(primary.hold().source().id())) {
            throw validation("Training export primary differs from its canonical source vector");
        }
        return prepare(feature, primary.hold().source().snapshot(), primary.session(), requestedBy, compiled, members,
                Optional.empty(), materializedVector, privateMaterialized, typedInventory,
                targetBinding, typedOssWorkers, bindings);
    }

    private Prepared prepare(ExportDefinition feature, String sourceSnapshot, ConnectorSession connectorSession,
            String requestedBy, AuthorizedRelation compiled, List<RetainedTrainingExportSources.Member> members,
            Optional<SnapshotGenerationSplitPlanner.ProtectedSource> featureSource,
            boolean materializedVector, boolean privateMaterialized, Optional<String> typedInventory) {
        return prepare(feature, sourceSnapshot, connectorSession, requestedBy, compiled, members, featureSource,
                materializedVector, privateMaterialized, typedInventory, Optional.empty(), java.util.Set.of(),
                FeatureExportBindings.NONE);
    }

    private Prepared prepare(ExportDefinition feature, String sourceSnapshot, ConnectorSession connectorSession,
            String requestedBy, AuthorizedRelation compiled, List<RetainedTrainingExportSources.Member> members,
            Optional<SnapshotGenerationSplitPlanner.ProtectedSource> featureSource,
            boolean materializedVector, boolean privateMaterialized, Optional<String> typedInventory,
            Optional<IndependentTarget> targetBinding,
            java.util.Set<String> typedOssWorkers, FeatureExportBindings bindings) {
        Objects.requireNonNull(bindings, "bindings");
        boolean typedOss = targetBinding.filter(
                IndependentTarget::oss).isPresent();
        boolean ossSource = targetBinding.filter(IndependentTarget::ossSource).isPresent();
        if ((typedOss || ossSource) != !typedOssWorkers.isEmpty()) {
            throw validation("Typed OSS storage pair lacks its signed Workers");
        }
        Objects.requireNonNull(feature, "feature must not be null");
        Objects.requireNonNull(connectorSession, "connectorSession must not be null");
        requireText(sourceSnapshot, "sourceSnapshot");
        requireText(requestedBy, "requestedBy");
        var source = parseSource(feature.sourceTable());
        if (!feature.tenantId().equals(connectorSession.getProperties().get("tenant_id"))
                || !requestedBy.equals(connectorSession.getUser())
                || (members.isEmpty() && (compiled.sources().size() != 1
                    || !compiled.sources().get(0).qualifiedName().equals(source.toString())))) {
            throw new org.pangrova.security.api.exception.AccessDeniedException(
                    "Tabular export must bind the current authenticated principal, tenant and exact compiled source");
        }
        // Output ownership is independent of source ordering for retained materialized vectors.
        // The actual target ALTER is part of the immutable deferred authorization scope below.
        var destination = members.isEmpty() ? null : materializedVector || targetBinding.isPresent()
                ? RetainedCatalogDeployment.open(catalogs, feature.catalog(), feature.tenantId())
                : members.get(0).deployment();
        var storageScope = destination == null ? null : TrainingDatasetStorageAuthority.bindDeployment(
                destination, baseArtifactUri + "/v2", privateMaterialized || typedOss);
        if (materializedVector && !privateMaterialized || targetBinding.isPresent()) {
            requireTypedDestination(storageScope, typedOss);
        }
        targetBinding.ifPresent(binding -> {
            if (!Sha256Digests.matchesSha256(storageScope.getCatalog().toByteArray(), binding.binding())) {
                throw validation("Independent typed target deployment changed after definition enrollment");
            }
        });
        var sourcePlan = members.isEmpty() ? planFeatureSource(
                source, sourceSnapshot, connectorSession, featureSource.orElseThrow())
                : RetainedTrainingExportSources.plan(feature.tenantId(), requestedBy, compiled, members, splitPlanner);
        if (ossSource) requireOriginalOssIceberg(sourcePlan.splits().get(source.toString()));
        if (materializedVector && !privateMaterialized) {
            validatePublicMaterializedCompilation(compiled);
            RetainedTrainingExportSources.requireExactPublicReaders(feature.tenantId(), members, sourcePlan);
        }
        boolean singleton = feature.kind() == CatalogExportKind.FEATURE_VIEW || (members.size() == 1
                && members.get(0).authoritative().isEmpty() && !materializedVector && !privateMaterialized);
        boolean generatedExport = generatedExports.isPresent() && singleton
                && FeatureExportStageGraph.consumesGeneratedInputs(compiled.stageGraph());
        var splits = generatedExport ? bindGeneratedSourceDeployment(sourcePlan.splits(),
                featureSource.map(SnapshotGenerationSplitPlanner.ProtectedSource::deployment)
                        .orElseGet(() -> members.get(0).deployment())) : sourcePlan.splits();
        String storageScopeDigest = storageScope == null ? "" : Sha256Digests.sha256Hex(storageScope.toByteArray());
        var allocation = storageScope == null || splits.size() != 1
                ? java.util.Optional.<TrainingExportPartitionPlanner.Allocation>empty()
                : TrainingExportPartitionPlanner.plan(compiled, splits.get(source.toString()));
        // Non-independent training and feature exports both freeze the compiler's exact
        // stage-local scan allocation. Only the proven independent scan may resize partitions.
        var fixedAllocation = allocation.isEmpty()
                ? java.util.Optional.of(FeatureExportStageGraph.fixedAllocation(compiled.stageGraph(),
                        splits, generatedExport, bindings.stages(), bindings.models()))
                : java.util.Optional.<FeatureExportStageGraph.FixedAllocation>empty();
        var generatedPreparation = prepareGeneratedExport(feature, requestedBy, compiled, splits,
                fixedAllocation, allocation, generatedExport);
        var generatedRelational = generatedPreparation.map(GeneratedPreparation::relational);
        String allocationDigest = fixedAllocation.map(FeatureExportStageGraph.FixedAllocation::sha256)
                .orElseGet(() -> allocation.map(TrainingExportPartitionPlanner.Allocation::sha256)
                        .orElse("fixed-topology"));
        if (generatedRelational.isPresent()) {
            var generated = generatedRelational.orElseThrow();
            var digest = Sha256Digests.sha256();
            Sha256Digests.updateUtf8Frame(digest, "generated-export-publication-v1");
            Sha256Digests.updateUtf8Frame(digest, allocationDigest);
            Sha256Digests.updateUtf8Frame(digest, Sha256Digests.sha256Hex(generated.planBytes()));
            Sha256Digests.updateUtf8Frame(digest, Sha256Digests.sha256Hex(OperatorBindingSet.newBuilder()
                    .addAllBindings(generated.operatorBindings()).build().toByteArray()));
            allocationDigest = HexFormat.of().formatHex(digest.digest());
        }
        long sourceReadBudget = members.size() > 1 && hasLocalComputeReads(compiled)
                ? retainedComputeSourceReadBytesPerTask : 0;
        if (sourceReadBudget > 0) {
            var digest = Sha256Digests.sha256();
            Sha256Digests.updateUtf8Frame(digest, "retained-source-read-budget-v1");
            Sha256Digests.updateUtf8Frame(digest, allocationDigest);
            Sha256Digests.updateUtf8Frame(digest, Long.toString(sourceReadBudget));
            allocationDigest = HexFormat.of().formatHex(digest.digest());
        }
        DeferredAuthorizationScope authorizationScope = authorizationScope(feature, compiled);
        var physicalSchema = storageScope == null ? null : trainingOutputSchema(compiled);
        var logicalTypes = physicalSchema == null ? List.<org.pangrova.protocol.v2.ResultColumnLogicalType>of()
                : typedOutputColumns(compiled, physicalSchema,
                        singleton && (generatedRelational.isPresent() || ossSource),
                        members.size() == 2 && materializedVector && !privateMaterialized
                                && typedInventory.isPresent());
        if (logicalTypes.isEmpty() != typedInventory.isEmpty()) {
            throw validation("Typed Dataset requires its independently accepted Native inventory");
        }
        if (!logicalTypes.isEmpty()) {
            // Different lease accounting must not silently reuse an old durable job and its immutable graph.
            var digest = Sha256Digests.sha256();
            Sha256Digests.updateUtf8Frame(digest, "typed-terminal-exact-source-reservation-v1");
            Sha256Digests.updateUtf8Frame(digest, allocationDigest);
            allocationDigest = HexFormat.of().formatHex(digest.digest());
        }
        var logicalDigest = physicalSchema == null ? "" : HexFormat.of().formatHex(
                org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(physicalSchema, logicalTypes)
                        .toByteArray());
        GenerationPlan plan = TabularExportPlanBuilder.build(compiled.planBytes(), logicalTypes);
        String physicalSchemaSha256 = physicalSchema == null ? ""
                : Sha256Digests.sha256Hex(physicalSchema.toByteArray());
        ExportIdentity identity = exportIdentity(feature, sourceSnapshot, requestedBy, compiled,
                authorizationScope, storageScopeDigest, physicalSchemaSha256, logicalDigest,
                allocationDigest, sourcePlan.snapshots(), sourcePlan.vectorIdentity());
        ArtifactWriteBinding output = outputBinding(
                plan, identity.artifactId(), identity.generation(), identity.sourceId(),
                sourceSnapshot, identity.stagingUri(), identity.dependencies());
        ArtifactStorageAuthority storage = null;
        Optional<TrainingDatasetStorageAuthority.DeclaredProfile> declaredProfile = Optional.empty();
        if (storageScope != null) {
            storage = TrainingDatasetStorageAuthority.bindDeployment(destination, identity.stagingUri(),
                    privateMaterialized || typedOss);
            if (!storage.getCatalog().equals(storageScope.getCatalog())
                    || storage.getRequireS3Version() != storageScope.getRequireS3Version()
                    || storage.getExactRevisionProvider() != storageScope.getExactRevisionProvider()) {
                throw validation("Training Dataset storage deployment changed during export preparation");
            }
            if (!logicalTypes.isEmpty()) requireTypedDestination(storage, typedOss);
            declaredProfile = TrainingDatasetStorageAuthority.requireDeclaredProfile(
                    storage, destination.descriptor(), profiles);
            var ordered = output.toBuilder().setStorageAuthority(storage)
                    .setTabularOutputCohort(TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1)
                    .setTabularOutputSchema(physicalSchema).addAllTabularOutputLogicalTypes(logicalTypes);
            declaredProfile.flatMap(TrainingDatasetStorageAuthority.DeclaredProfile::multipartWrite)
                    .ifPresent(policy -> ordered.setVerifiedMultipart(
                            org.pangrova.protocol.v2.VerifiedMultipartWrite.newBuilder()
                                    .setEncryption(policy.encryption()).setKmsKeyId(policy.kmsKeyId())
                                    .setExpectedBucketOwner(policy.expectedBucketOwner().orElse(""))));
            output = ordered.build();
        }
        var sinkBuilder = OperatorBinding.newBuilder()
                .setPlanNodeId(plan.planNodeId())
                .setCapability(plan.capability())
                .setOutputArtifact(output);
        if (storage != null) {
            // This is a durable per-attempt transfer allowance, not a memory/spill allocation.
            // Native writes sequential bounded IPC streams and a single accepted page cohort.
            sinkBuilder.setResources(OperatorResourceRequirement.newBuilder()
                    .setObjectStoreReadBytes(output.hasVerifiedMultipart()
                            ? Math.addExact(MEMORY_BYTES, SPILL_BYTES) : MEMORY_BYTES)
                    .setObjectStoreWriteBytes(TabularOutputCohortContract.MAX_PAGE_WRITE_BYTES));
        }
        OperatorBinding sink = sinkBuilder.build();
        generatedPreparation.ifPresent(generated ->
                requireGeneratedWorker(feature.tenantId(), generated, sink, typedInventory,
                        typedOssWorkers, ossSource));
        var prepared = FeatureExportStageGraph.prepare(compiled.stageGraph(), identity.jobId(), splits, sink,
                MAX_ATTEMPTS, allocation, fixedAllocation, sourceReadBudget, generatedRelational,
                bindings.stages(), bindings.models());
        List<GenerationPage> pages = prepared.pages();
        Instant now = Instant.now();
        GenerationJob job = buildJob(
                identity, sourceSnapshot, plan, pages.size(), now);
        GenerationDispatchSpec dispatch = dispatchSpec(
                identity, prepared.graph(), requestedBy, authorizationScope);
        CatalogExportRequest request = exportRequest(feature, identity, requestedBy, now);
        if (destination != null) destination.verifyCurrent();
        members.forEach(member -> member.deployment().verifyCurrent());
        return new Prepared(request, job, dispatch, pages, storage, declaredProfile);
    }

    private static Map<String, List<GenerationSplit>> bindGeneratedSourceDeployment(
            Map<String, List<GenerationSplit>> sources, RetainedCatalogDeployment deployment) {
        var expected = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(deployment.descriptor());
        var result = new java.util.LinkedHashMap<String, List<GenerationSplit>>();
        sources.forEach((id, splits) -> {
            var bound = new java.util.ArrayList<GenerationSplit>();
            for (var split : splits) {
                try {
                    var data = org.pangrova.protocol.v2.DataSplit.parseFrom(split.canonicalSplitBytes());
                    if (data.hasCatalog() && !data.getCatalog().equals(expected)) {
                        throw validation("Generated export differs from the original exact source deployment");
                    }
                    bound.add(GenerationSplit.of(split.dataObjectId(),
                            data.toBuilder().setCatalog(expected).build().toByteArray()));
                } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                    throw validation("Generated export has malformed original source splits");
                }
            }
            result.put(id, List.copyOf(bound));
        });
        deployment.verifyCurrent();
        return Map.copyOf(result);
    }

    private record GeneratedPreparation(BoundExecutionPlan relational, GeneratedExportPartitionBudget.Maxima budget, org.pangrova.coordinator.generation.read.DurableGeneratedReads reads) {}

    private Optional<GeneratedPreparation> prepareGeneratedExport(ExportDefinition definition,String principal, AuthorizedRelation compiled,
            Map<String, List<GenerationSplit>> splits, Optional<FeatureExportStageGraph.FixedAllocation> fixed,
            Optional<TrainingExportPartitionPlanner.Allocation> independent, boolean generatedExport) {
        if (!FeatureExportStageGraph.consumesGeneratedInputs(compiled.stageGraph())) return Optional.empty();
        var admission = generatedExports.orElseThrow(() -> validation(
                "Durable export requires its retained generated-value publication for ASYNC input"));
        var graph = compiled.stageGraph();
        if (!generatedExport || graph.stages().size() != 1 || !graph.transfers().isEmpty() || splits.size() != 1) {
            throw validation("Generated export requires one complete local source and nonempty stage pages");
        }
        var pages = independent.map(TrainingExportPartitionPlanner.Allocation::pages)
                .orElseGet(() -> fixed.orElseThrow().pages(graph.stages().get(0).stageId()));
        if (pages.isEmpty() || pages.stream().anyMatch(List::isEmpty)) {
            throw validation("Generated export requires one complete local source and nonempty stage pages");
        }
        var selected = splits.entrySet().iterator().next();
        var decoded = new java.util.ArrayList<org.pangrova.protocol.v2.DataSplit>();
        for (var split : selected.getValue()) {
            try {
                decoded.add(org.pangrova.protocol.v2.DataSplit.parseFrom(split.canonicalSplitBytes()));
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw validation("Generated export has malformed original source splits");
            }
        }
        var budget = new GeneratedExportPartitionBudget(pages);
        var reads=admission.source().open(definition,principal);
        var prepared = FeatureExportStageGraph.prepareQualifiedGeneratedRelational(graph.stages().get(0),
                definition.tenantId(), Map.of(selected.getKey(), List.copyOf(decoded)), reads, budget::observe);
        if (prepared.operatorBindings().isEmpty()) {
            throw validation("Generated export has no qualified original publication binding");
        }
        return Optional.of(new GeneratedPreparation(prepared, budget.finish(prepared.operatorBindings()),reads));
    }

    /** No current-key path or unrelated format may stand in for its exact OSS source receipt. */
    static void requireOriginalOssIceberg(List<GenerationSplit> splits) {
        if (splits == null) throw validation("Iceberg OSS retained source allocation is absent");
        var exact = new java.util.ArrayList<org.pangrova.protocol.v2.DataSplit>();
        for (var split : splits) {
            try {
                var data = org.pangrova.protocol.v2.DataSplit.parseFrom(split.canonicalSplitBytes());
                if (!org.pangrova.protocol.source.ExactSourceReadContract.isManagedOssParquetRead(data)
                        || !data.hasIcebergExactTableRoot() || data.hasExternalIcebergRead()
                        || !data.getFileDetail().getIceberg().getDeleteFilesList().isEmpty()
                        || data.getFileDetail().getIndexEvalHintsCount() != 0) {
                    throw validation("Typed OSS source requires original exact managed Iceberg Parquet");
                }
                exact.add(data);
            } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
                throw validation("Typed OSS source split is malformed");
            }
        }
        if (!exact.isEmpty()) {
            org.pangrova.protocol.source.ExactSourceReadContract.requireManagedOssReadCohort(exact);
        }
    }

    private void requireGeneratedWorker(String tenant, GeneratedPreparation generated, OperatorBinding sink,
            Optional<String> typedInventory, java.util.Set<String> typedOssWorkers, boolean ossSource) {
        var bindings = new java.util.ArrayList<>(generated.relational().operatorBindings());
        if (bindings.stream().anyMatch(binding -> !binding.getCapability().equals(
                BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef()))) {
            throw validation("Generated export requires its exact Native background overlay role");
        }
        long requiredBytes = generated.budget().maximumCacheBytes();
        bindings.add(sink);
        java.util.function.Predicate<org.pangrova.coordinator.worker.WorkerInfo> admissible = worker ->
                worker != null && worker.workerExecutionIdentity() != null && requiredBytes > 0
                        && (typedOssWorkers.isEmpty() || typedOssWorkers.contains(worker.workerId()))
                        && (!ossSource || generated.reads()
                                .supportsOriginalIcebergOssWorker(worker))
                        && worker.capabilityInventory().getImmutableArtifactCacheCapacityBytes() >= requiredBytes
                        && typedInventory.map(digest -> Sha256Digests.matchesSha256(
                                worker.capabilityInventory().toByteArray(), digest)).orElse(true)
                        && WorkerCapabilityMatcher.supports(worker.capabilityInventory(), bindings)
                        && generated.reads().supportsDurableWorker(tenant, bindings, worker,
                                generated.budget().maximumRemoteBytes());
        var selected = generatedExports.orElseThrow().workers().selectMatching(tenant, admissible);
        if (!admissible.test(selected)) {
            throw validation("Generated export requires a Worker with the exact Native v3 overlay "
                    + "and export capability");
        }
    }

    /** Rechecks the exact declared non-secret profile immediately before the first durable export binding. */
    void verifyPreparedStorageProfile(Prepared prepared, String tenant) {
        if (prepared.declaredProfile().isEmpty()) return;
        var storage = Objects.requireNonNull(prepared.storageAuthority());
        var deployment = RetainedCatalogDeployment.open(catalogs, storage.getCatalog().getCatalogName(), tenant);
        var policy = TrainingDatasetStorageAuthority.requireDeclaredProfile(storage, deployment.descriptor(), profiles);
        if (!policy.equals(prepared.declaredProfile())) {
            throw validation("Declared artifact storage profile changed during export preparation");
        }
        deployment.verifyCurrent();
    }

    private RetainedTrainingExportSources.Selection planFeatureSource(QualifiedTableName source, String snapshot,
            ConnectorSession session, SnapshotGenerationSplitPlanner.ProtectedSource selected) {
        return RetainedTrainingExportSources.Selection.single(source, snapshot,
                splitPlanner.enumerateSelected(source, snapshot, session, selected.read(), selected.deployment()));
    }

    static NamedStruct trainingOutputSchema(AuthorizedRelation compiled) {
        try {
            var plan = SubstraitPlanCodec.parse(compiled.planBytes());
            if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()) {
                throw validation("Training export requires exactly one canonical relational root");
            }
            var schema = SubstraitRelationLayout.rootSchema(plan.getRelations(0).getRoot());
            if (!SubstraitRelationLayout.topLevelNames(schema).equals(compiled.outputNames())
                    || schema.getStruct().getNullability() != Type.Nullability.NULLABILITY_REQUIRED) {
                throw validation("Training physical schema differs from compiled projection");
            }
            return schema;
        } catch (java.io.IOException invalidPlan) {
            throw validation("Training export physical schema cannot be decoded");
        }
    }

    /** Exact original singleton typed compiler output, generated overlay or qualified stored physical source. */
    static List<org.pangrova.protocol.v2.ResultColumnLogicalType> typedOutputColumns(AuthorizedRelation compiled,
            NamedStruct physical, boolean qualifiedGeneratedSingleton) {
        return typedOutputColumns(compiled, physical, qualifiedGeneratedSingleton, false);
    }

    static List<org.pangrova.protocol.v2.ResultColumnLogicalType> typedOutputColumns(AuthorizedRelation compiled,
            NamedStruct physical, boolean qualifiedGeneratedSingleton, boolean qualifiedPhysicalShuffle) {
        boolean declared = compiled.outputTypeNames().stream().anyMatch(TrainingDatasetVectorProjection::declared);
        var stages = compiled.stageGraph().stages();
        var terminal = stages.stream().filter(stage -> "OUTPUT".equals(stage.taskType())).findFirst().orElseThrow();
        if (terminal.resultColumnTypes().isEmpty() && !declared) return List.of();
        if (qualifiedPhysicalShuffle) {
            var columns = RetainedTypedShuffleContract.require(compiled);
            org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(physical, columns);
            return columns;
        }
        if (!qualifiedGeneratedSingleton || stages.size() != 1 || compiled.sources().size() != 1
                || !compiled.stageGraph().transfers().isEmpty()
                || !terminal.outputNames().equals(compiled.outputNames())) {
            throw validation("Typed Dataset export requires its qualified original singleton generated-value stage");
        }
        var columns = terminal.resultColumnTypes();
        org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(physical, columns);
        var ordinals = columns.stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                org.pangrova.protocol.v2.ResultColumnLogicalType::getColumnIndex, column -> column.getLogicalType()));
        for (int i = 0; i < compiled.outputTypeNames().size(); i++) {
            var type = compiled.outputTypeNames().get(i);
            var logical = ordinals.get(i);
            if (TrainingDatasetVectorProjection.declared(type) != (logical != null)
                    || (logical != null && !type.equals(logical.getCanonicalSql()))) {
                throw validation("Typed Dataset output differs from its original compiled declaration");
            }
        }
        return List.copyOf(columns);
    }

    private ExportIdentity exportIdentity(
            ExportDefinition feature, String sourceSnapshot, String principal, AuthorizedRelation compiled,
            DeferredAuthorizationScope authorizationScope, String storageScopeDigest, String physicalSchemaSha256,
            String logicalDigest, String allocationDigest, Map<String, String> snapshots, String vectorIdentity) {
        String tenantId = feature.tenantId();
        String artifactId = feature.artifactId();
        String generation = Sha256Digests.sha256Hex(
                (feature.definitionSha256() + "\n" + sourceSnapshot + "\n" + principal
                        + "\n" + compiled.effectivePlanDigest() + "\n"
                        + Sha256Digests.sha256Hex(compiled.planBytes()) + "\n" + compiled.stageGraph().sha256()
                        + "\n" + DeferredAuthorizationScopeCodec.sha256(authorizationScope)
                        + (feature.kind() == CatalogExportKind.FEATURE_VIEW
                                ? "\nfeature-partition-allocation-v1:" + allocationDigest : "")
                        + (storageScopeDigest.isEmpty() ? "" : "\ntraining-storage-v1:" + storageScopeDigest
                                + "\ntraining-tabular-output-ordered-chunks-v1"
                                + "\ntraining-output-schema-v1:" + physicalSchemaSha256
                                + (logicalDigest.isEmpty() ? "" : "\ntraining-output-logical-types-v1:" + logicalDigest)
                                + "\ntraining-partition-allocation-v1:" + allocationDigest
                                + (vectorIdentity.isEmpty() ? ""
                                        : "\nretained-export-input-vector-v1:" + vectorIdentity)))
                        .getBytes(StandardCharsets.UTF_8));
        String tenantScope = Sha256Digests.sha256Hex(tenantId).substring(0, 32);
        String artifactDigest = Sha256Digests.sha256Hex(artifactId);
        String jobId = "tabular-export:tenant-" + tenantScope + ":"
                + artifactDigest.substring(0, 32) + ":" + generation;
        String stagingUri = baseArtifactUri + "/v2/tenants/" + tenantScope
                + "/exports/" + artifactDigest + "/generation-" + generation;
        GenerationDependencySet dependencies = physicalSchemaSha256.isEmpty()
                ? GenerationDependencySet.sourceSnapshot(feature.sourceTable(), sourceSnapshot)
                : logicalDigest.isEmpty() ? GenerationDependencySet.sourceSnapshotsWithOutputSchema(
                        snapshots, physicalSchemaSha256)
                        : GenerationDependencySet.sourceSnapshotsWithTypedOutputSchema(
                                snapshots, physicalSchemaSha256, logicalDigest);
        return new ExportIdentity(
                tenantId, feature.sourceTable(), artifactId, generation,
                jobId, stagingUri, dependencies);
    }

    private static GenerationJob buildJob(
            ExportIdentity identity,
            String sourceSnapshot,
            GenerationPlan plan,
            int pageCount,
            Instant now) {
        GenerationJobState state = pageCount == 0
                ? GenerationJobState.READY_TO_PUBLISH
                : GenerationJobState.QUEUED;
        return new GenerationJob(
                identity.tenantId(), identity.jobId(), identity.artifactId(),
                GenerationOutputTypeIds.TABULAR_EXPORT, identity.generation(), identity.sourceId(),
                sourceSnapshot, GenerationExecutionKind.EXPORT, identity.dependencies(),
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, identity.stagingUri(),
                plan.format().getFormatId(), plan.format().getMajorVersion(),
                plan.format().getMinorVersion(), HexFormat.of().formatHex(
                        plan.format().getSchemaSha256().toByteArray()),
                plan.format().getWriterBuildId(), "", identity.jobId(), pageCount, 0,
                state, 0, now, now, now);
    }

    private static GenerationDispatchSpec dispatchSpec(
            ExportIdentity identity,
            GenerationStageGraph graph,
            String requestedBy,
            DeferredAuthorizationScope authorizationScope) {
        return GenerationDispatchSpecFactory.create(
                identity.jobId(), graph,
                identity.tenantId(), requestedBy, authorizationScope,
                new GenerationDispatchSpec.ResourceGrant(
                        MEMORY_BYTES, 1, SPILL_BYTES, TIMEOUT_MILLIS));
    }

    static DeferredAuthorizationScope authorizationScope(
            ExportDefinition feature, AuthorizedRelation compiled) {
        var permissions = new java.util.ArrayList<>(compiled.requireReadPermissions());
        var target = new DeferredAuthorizationScope.TablePermission(
                new QualifiedTableName(feature.catalog(), feature.schema(), feature.name()),
                Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE,
                DeferredAuthorizationScope.PolicySnapshot.empty());
        permissions.add(target);
        return new DeferredAuthorizationScope(permissions, java.util.Optional.empty());
    }

    private static CatalogExportRequest exportRequest(
            ExportDefinition feature,
            ExportIdentity identity,
            String requestedBy,
            Instant now) {
        return new CatalogExportRequest(
                identity.tenantId(), feature.kind(),
                feature.catalog(), feature.schema(), feature.name(), feature.version(), identity.generation(),
                identity.artifactId(), identity.jobId(), identity.dependencies().sha256(),
                requestedBy, now);
    }

    private static ArtifactWriteBinding outputBinding(
            GenerationPlan plan, String artifactId, String generation,
            String sourceId, String snapshot, String stagingUri,
            GenerationDependencySet dependencies) {
        ArtifactWriteBinding.Builder output = ArtifactWriteBinding.newBuilder()
                .setArtifactId(artifactId)
                .setArtifactType(GenerationOutputTypeIds.TABULAR_EXPORT)
                .setGeneration(generation)
                .setSourceId(sourceId)
                .setSourceSnapshot(snapshot)
                .setStagingUri(stagingUri)
                .setFormat(plan.format())
                .setExecutionKind(org.pangrova.protocol.v2.ArtifactExecutionKind
                        .ARTIFACT_EXECUTION_KIND_EXPORT)
                .setDependencySetChecksum(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(
                                HexFormat.of().parseHex(dependencies.sha256()))))
                .setEmptyPartitionPolicy(
                        org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                                .ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS);
        dependencies.dependencies().forEach(dependency -> output.addDependencies(
                org.pangrova.protocol.v2.ArtifactDependency.newBuilder()
                        .setKind(dependency.kind())
                        .setId(dependency.id())
                        .setVersion(dependency.version())));
        return output.build();
    }

    private static org.pangrova.connector.api.metadata.table.QualifiedTableName parseSource(
            String source) {
        String[] parts = source.split("\\.", -1);
        if (parts.length != 3 || java.util.Arrays.stream(parts).anyMatch(String::isBlank)) {
            throw validation("Tabular export source must be catalog.schema.table");
        }
        return new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                parts[0], parts[1], parts[2]);
    }

    private static PangrovaException validation(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }

    record ExportDefinition(String tenantId, CatalogExportKind kind, String catalog, String schema,
                            String name, long version, String sourceTable,
                            String definitionSha256, String artifactId) {}

    record Prepared(CatalogExportRequest request, GenerationJob job, GenerationDispatchSpec dispatch,
                    List<GenerationPage> pages, ArtifactStorageAuthority storageAuthority,
                    Optional<TrainingDatasetStorageAuthority.DeclaredProfile> declaredProfile) {}

    private record ExportIdentity(
            String tenantId,
            String sourceId,
            String artifactId,
            String generation,
            String jobId,
            String stagingUri,
            GenerationDependencySet dependencies) {}
}
