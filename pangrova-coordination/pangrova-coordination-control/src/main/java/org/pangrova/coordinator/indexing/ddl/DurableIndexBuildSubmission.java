package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.protocol.execution.BoundExecutionPlan;

import com.google.protobuf.ByteString;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeGeneratedVectorIdentity;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.planner.generation.GenerationPlan;
import org.pangrova.protocol.storage.NativeIndexOutputStorageContract;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.generation.GeneratedValuesOverlayPlanBinder;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.NamedValue;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Builds immutable metadata records for one durable Native index submission. */
record DurableIndexBuildSubmission(
        GenerationJob job,
        GenerationDispatchSpec dispatch) {

    // The sole production write route uses a deployment-admitted versioned root.
    // This capability must not be derived from index properties or any source read grant.
    static DurableIndexBuildSubmission create(Definition definition, VersionedOutput admitted) {
        return create(definition, admitted, null);
    }

    /** Freezes a bound input in the original graph. This does not grant access or acquire either owner. */
    static DurableIndexBuildSubmission create(Definition definition, VersionedOutput admitted,
            GeneratedIndexInput input) {
        Objects.requireNonNull(admitted, "Original versioned Native index output is required");
        String sourceId = String.join(".",
                definition.table().catalog(), definition.table().schema(),
                definition.table().table());
        GenerationDependencySet dependencies = GenerationDependencySet.nativeSourceSnapshot(
                sourceId, definition.descriptor().buildSnapshotId(), definition.sourceProof());
        byte[] plan = definition.plan().planBytes();
        var inputs = List.<OperatorBinding>of();
        var models = List.<ModelSnapshot>of();
        if (input != null) {
            var bound = bindGeneratedInput(definition, sourceId, input);
            plan = bound.planBytes();
            inputs = bound.operatorBindings();
            models = List.of(input.model());
            dependencies = GenerationDependencySet.nativeGeneratedVectorSourceSnapshot(
                    sourceId, definition.descriptor().buildSnapshotId(), input.identity());
        }
        ArtifactWriteBinding output = outputBinding(
                definition, sourceId, dependencies);
        ArtifactWriteBinding frozen = NativeIndexOutputStorageContract.freezeOriginalTemplate(
                definition.tenantId(), definition.stagingUri(), admitted.authority(), output);
        OperatorBinding binding = OperatorBinding.newBuilder()
                .setPlanNodeId(definition.plan().planNodeId())
                .setCapability(definition.plan().capability())
                .setOutputArtifact(frozen)
                .setResources(OperatorResourceRequirement.newBuilder()
                        .setObjectStoreReadBytes(admitted.readBytes()).setObjectStoreWriteBytes(admitted.writeBytes()))
                .build();
        GenerationJob job = buildJob(
                definition, sourceId, dependencies, output);
        var bindings = OperatorBindingSet.newBuilder().addBindings(binding).addAllBindings(inputs).build();
        var template = input == null ? GenerationStageTemplate.of(bindings.toByteArray(), List.of(), List.of())
                : GenerationStageTemplateCodec.freeze(new BoundExecutionPlan(plan, bindings.getBindingsList()), models);
        GenerationDispatchSpec dispatch = GenerationDispatchSpecFactory.create(
                definition.jobId(),
                        org.pangrova.generation.submission.GenerationStageGraphFactory.forArtifactPages(
                        plan, template, definition.pages(), models),
                definition.tenantId(), definition.principal(),
                org.pangrova.security.api.authorization.DeferredAuthorizationScope.raw(
                        definition.table(), java.util.Set.copyOf(definition.descriptor().columnNames()),
                        definition.table()),
                definition.resourceGrant());
        return new DurableIndexBuildSubmission(job, dispatch);
    }

    private static org.pangrova.protocol.execution.BoundExecutionPlan bindGeneratedInput(
            Definition definition, String sourceId, GeneratedIndexInput input) {
        requireGeneratedIdentity(definition, input);
        var operator = input.overlay();
        requireGeneratedOverlay(definition, operator);
        requireGeneratedPublication(definition, sourceId, input);
        var table = definition.table();
        try {
            return GeneratedValuesOverlayPlanBinder.bindNativeVectorBuild(
                    io.substrait.proto.Plan.parseFrom(definition.plan().planBytes()),
                    new GeneratedValuesOverlayPlanBinder.ReadOverlay(0,
                            List.of(table.catalog(), table.schema(), table.table()),
                            input.identity().publication().targetColumn(), operator));
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Generated ANN requires a valid original sink", invalid);
        }
    }

    private static void requireGeneratedIdentity(Definition definition, GeneratedIndexInput input) {
        var publication = input.identity().publication();
        if (!GenerationOutputTypeIds.VECTOR_INDEX.equals(definition.artifactType()) || definition.pages().isEmpty()
                || !definition.sourceProof().equals(input.identity().source())
                || !definition.descriptor().columnNames().equals(List.of(publication.targetColumn()))
                || !Sha256Digests.equalSha256(input.model().signature(), publication.modelSignatureSha256())
                || !Sha256Digests.equalSha256(modelArtifact(input.model()), publication.modelArtifactSha256())) {
            throw new IllegalArgumentException("Generated ANN does not bind its exact original input and model");
        }
    }

    private static void requireGeneratedOverlay(Definition definition, OperatorBinding operator) {
        if (!operator.getCapability().equals(BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef())
                || operator.getPlanNodeId().equals(definition.plan().planNodeId())
                || operator.getArtifactsCount() != 1 || operator.hasOutputArtifact() || operator.hasModel()
                || !operator.hasResources() || operator.getResources().getObjectStoreReadBytes() <= 0
                || operator.getResources().getFillKeys() <= 0
                || operator.getResources().getObjectStoreWriteBytes() != 0) {
            throw new IllegalArgumentException("Generated ANN requires the exact background overlay extent");
        }
    }

    private static void requireGeneratedPublication(Definition definition, String sourceId, GeneratedIndexInput input) {
        var publication = input.identity().publication();
        var template = input.overlay().getArtifacts(0);
        if (!GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(template.getArtifactType())
                || !template.getFormat().equals(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                || !template.getRowLocator().equals(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                || !sourceId.equals(template.getSourceId())
                || !definition.descriptor().buildSnapshotId().equals(template.getSourceSnapshot())
                || !publication.artifactId().equals(template.getArtifactId())
                || !publication.generation().equals(template.getGeneration())
                || !Sha256Digests.equalSha256(publication.manifestSha256(), template.getReadEpoch())) {
            throw new IllegalArgumentException("Generated ANN template does not match its original publication");
        }
    }

    private static String modelArtifact(ModelSnapshot model) {
        return model.deploymentVersion().startsWith("sha256:")
                ? model.deploymentVersion().substring("sha256:".length()) : model.deploymentVersion();
    }

    record GeneratedIndexInput(NativeGeneratedVectorIdentity identity, OperatorBinding overlay, ModelSnapshot model) {
        GeneratedIndexInput {
            Objects.requireNonNull(identity, "identity");
            Objects.requireNonNull(overlay, "overlay");
            Objects.requireNonNull(model, "model");
        }
    }

    /** An older bound job cannot be replayed as this new exact write contract. */
    static void requireStoredOutput(GenerationDispatchSpec dispatch, VersionedOutput admitted) {
        boolean found = false;
        try {
            for (var stage : dispatch.stageGraph().stages()) {
                var bindings = OperatorBindingSet.parseFrom(stage.bindingSetBytes());
                for (var operator : bindings.getBindingsList()) {
                    if (!operator.hasOutputArtifact()) {
                        continue;
                    }
                    found = true;
                    var bound = operator.getOutputArtifact();
                    if (!bound.hasStorageAuthority() || !admitted.authority().equals(bound.getStorageAuthority())
                            || !operator.hasResources()
                            || operator.getResources().getObjectStoreReadBytes() != admitted.readBytes()
                            || operator.getResources().getObjectStoreWriteBytes() != admitted.writeBytes()) {
                        throw new IllegalStateException("Stored Native index task has a different original output");
                    }
                }
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalStateException("Invalid stored Native index output plan", invalid);
        }
        if (!found) {
            throw new IllegalStateException("Stored Native index task has no original versioned output");
        }
    }

    private static ArtifactWriteBinding outputBinding(
            Definition definition,
            String sourceId,
            GenerationDependencySet dependencies) {
        return ArtifactWriteBinding.newBuilder()
                .setArtifactId(definition.descriptor().indexId())
                .setArtifactType(definition.artifactType())
                .setGeneration(definition.generation())
                .setSourceId(sourceId)
                .setSourceSnapshot(definition.descriptor().buildSnapshotId())
                .setStagingUri(definition.stagingUri())
                .setFormat(definition.plan().format())
                .setEncryptionKeyRef(definition.descriptor().properties()
                        .getOrDefault("encryption_key_ref", ""))
                .addAllProperties(definition.buildProperties())
                .setRowLocator(definition.plan().rowLocator())
                .setExecutionKind(org.pangrova.protocol.v2.ArtifactExecutionKind
                        .ARTIFACT_EXECUTION_KIND_BUILD)
                .addAllDependencies(dependencies.dependencies().stream().map(dependency ->
                        ArtifactDependency.newBuilder().setKind(dependency.kind()).setId(dependency.id())
                                .setVersion(dependency.version()).build()).toList())
                .setDependencySetChecksum(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(
                                HexFormat.of().parseHex(dependencies.sha256()))))
                .setEmptyPartitionPolicy(definition.pages().isEmpty()
                        ? org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                                .ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS
                        : org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                                .ARTIFACT_EMPTY_PARTITION_POLICY_FORBID)
                .build();
    }

    private static GenerationJob buildJob(
            Definition definition,
            String sourceId,
            GenerationDependencySet dependencies,
            ArtifactWriteBinding output) {
        GenerationPlan plan = definition.plan();
        List<GenerationPage> pages = definition.pages();
        return new GenerationJob(
                definition.tenantId(), definition.jobId(),
                definition.descriptor().indexId(), definition.artifactType(),
                definition.generation(), sourceId,
                definition.descriptor().buildSnapshotId(), GenerationExecutionKind.BUILD,
                dependencies, emptyPolicy(definition),
                definition.stagingUri(), plan.format().getFormatId(),
                plan.format().getMajorVersion(), plan.format().getMinorVersion(),
                HexFormat.of().formatHex(plan.format().getSchemaSha256().toByteArray()),
                plan.format().getWriterBuildId(), output.getEncryptionKeyRef(),
                definition.idempotencyKey(), pages.size(), 0,
                pages.isEmpty() ? GenerationJobState.READY_TO_PUBLISH
                        : GenerationJobState.QUEUED,
                0, definition.descriptor().updatedAt(),
                definition.now(), definition.now());
    }

    private static GenerationEmptyPartitionPolicy emptyPolicy(Definition definition) {
        return definition.pages().isEmpty()
                ? GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS
                : GenerationEmptyPartitionPolicy.FORBID;
    }

    record VersionedOutput(ArtifactStorageAuthority authority, long readBytes, long writeBytes) {
        VersionedOutput {
            Objects.requireNonNull(authority, "authority");
            if (readBytes <= 0 || writeBytes <= 0) {
                throw new IllegalArgumentException("Versioned index output requires explicit transfer limits");
            }
        }
    }

    record Definition(
            String tenantId,
            String principal,
            String jobId,
            IndexDescriptor descriptor,
            QualifiedTableName table,
            NativeSourceIdentity sourceProof,
            GenerationPlan plan,
            String artifactType,
            List<NamedValue> buildProperties,
            List<GenerationPage> pages,
            String generation,
            String stagingUri,
            String idempotencyKey,
            GenerationDispatchSpec.ResourceGrant resourceGrant,
            Instant now) {}
}
